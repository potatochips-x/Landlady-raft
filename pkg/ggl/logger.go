// Package ggl 为 Landlady 提供统一的日志入口。
//
// ggl 基于标准库 log/slog，不额外引入日志框架：业务代码只依赖这里的
// Debug/Info/Warn/Error 等函数，输出格式、级别和落盘位置由配置统一决定。
// 通过 Init 可以安全地重复初始化（例如测试或配置热加载场景）；未初始化时
// 默认把 Info 及以上级别以文本格式写到 stderr，不会因为忘记初始化而 panic。
package ggl

import (
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

// Config 描述 ggl 的输出行为。
type Config struct {
	Level      string // debug / info / warn / error，空值表示 info
	Format     string // json / console，空值表示 json
	OutputPath string // stdout / stderr / 文件路径，空值表示 stdout
	AddSource  bool   // 是否输出调用日志的文件名和行号
}

type loggerState struct {
	mu     sync.RWMutex
	logger *slog.Logger
	level  slog.Level
	closer io.Closer
}

func newDefaultLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
}

var global = &loggerState{
	logger: newDefaultLogger(),
	level:  slog.LevelInfo,
}

// Init 校验配置并替换全局 logger。校验或打开文件失败时，原有 logger 保持不变。
func Init(cfg Config) error {
	level, err := parseLevel(cfg.Level)
	if err != nil {
		return err
	}

	format := strings.ToLower(strings.TrimSpace(cfg.Format))
	if format == "" {
		format = "json"
	}
	if format != "json" && format != "console" {
		return fmt.Errorf("ggl: unsupported format %q (want json or console)", cfg.Format)
	}

	output := strings.TrimSpace(cfg.OutputPath)
	var (
		writer io.Writer
		closer io.Closer
	)
	switch strings.ToLower(output) {
	case "", "stdout":
		writer = os.Stdout
	case "stderr":
		writer = os.Stderr
	default:
		// 传入原始 output；仅去掉首尾空白，保留路径中的空格。
		path := strings.TrimSpace(cfg.OutputPath)
		if dir := filepath.Dir(path); dir != "." {
			if err := os.MkdirAll(dir, 0o755); err != nil {
				return fmt.Errorf("ggl: create log directory %q: %w", dir, err)
			}
		}
		file, openErr := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if openErr != nil {
			return fmt.Errorf("ggl: open log file %q: %w", path, openErr)
		}
		writer = file
		closer = file
	}

	opts := &slog.HandlerOptions{Level: level, AddSource: cfg.AddSource}
	var handler slog.Handler
	if format == "json" {
		handler = slog.NewJSONHandler(writer, opts)
	} else {
		handler = slog.NewTextHandler(writer, opts)
	}
	next := slog.New(handler)

	global.mu.Lock()
	oldCloser := global.closer
	global.logger = next
	global.level = level
	global.closer = closer
	global.mu.Unlock()

	if oldCloser != nil {
		// 旧文件已不再被新 logger 使用；关闭失败不应让已经生效的新配置“看起来失败”。
		_ = oldCloser.Close()
	}
	return nil
}

func parseLevel(raw string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "info":
		return slog.LevelInfo, nil
	case "debug":
		return slog.LevelDebug, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return 0, fmt.Errorf("ggl: unsupported level %q (want debug, info, warn or error)", raw)
	}
}

// Logger 返回当前全局 logger。需要携带固定字段时，优先用 With。
func Logger() *slog.Logger {
	global.mu.RLock()
	defer global.mu.RUnlock()
	return global.logger
}

// With 返回带有固定键值对的 logger，例如 With("component", "health")。
func With(args ...any) *slog.Logger {
	return Logger().With(args...)
}

// Debug 输出调试日志。
func Debug(msg string, args ...any) { Logger().Debug(msg, args...) }

// Info 输出普通信息。
func Info(msg string, args ...any) { Logger().Info(msg, args...) }

// Warn 输出警告。
func Warn(msg string, args ...any) { Logger().Warn(msg, args...) }

// Error 输出错误。
func Error(msg string, args ...any) { Logger().Error(msg, args...) }

// Debugf 输出格式化后的调试日志。
func Debugf(format string, args ...any) { Logger().Debug(fmt.Sprintf(format, args...)) }

// Infof 输出格式化后的普通信息。
func Infof(format string, args ...any) { Logger().Info(fmt.Sprintf(format, args...)) }

// Warnf 输出格式化后的警告。
func Warnf(format string, args ...any) { Logger().Warn(fmt.Sprintf(format, args...)) }

// Errorf 输出格式化后的错误。
func Errorf(format string, args ...any) { Logger().Error(fmt.Sprintf(format, args...)) }

// Sync 保留给“退出前刷盘”的调用习惯。slog 的处理器同步写入，因此这里无需刷盘。
func Sync() error { return nil }

// Close 关闭由 Init 打开的文件并把全局 logger 恢复为默认的 stderr 文本输出。
// 多次调用是安全的。
func Close() error {
	global.mu.Lock()
	closer := global.closer
	global.logger = newDefaultLogger()
	global.level = slog.LevelInfo
	global.closer = nil
	global.mu.Unlock()

	if closer != nil {
		return closer.Close()
	}
	return nil
}
