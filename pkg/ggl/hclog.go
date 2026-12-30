package ggl

import (
	"context"
	"fmt"
	"io"
	"log"
	"log/slog"
	"strings"
	"sync"

	"github.com/hashicorp/go-hclog"
)

// HCLogger 把 hashicorp/go-hclog 风格的依赖（例如 hashicorp/raft）接到 ggl。
// 返回的 logger 在真正写日志时才读取当前全局配置，因此之后再调用 Init 也会生效。
func HCLogger(name string) hclog.Logger {
	return &hclogAdapter{name: name}
}

type hclogAdapter struct {
	name string
	args []any // 始终是规范的、偶数长度的键值对
}

var _ hclog.Logger = (*hclogAdapter)(nil)

func normalizeArgs(args []any) []any {
	out := make([]any, 0, len(args))
	for i := 0; i < len(args); {
		key, ok := args[i].(string)
		if ok && key != "" && i+1 < len(args) {
			out = append(out, key, args[i+1])
			i += 2
			continue
		}
		// 非法或落单的键不能丢，否则后面的键值对会整体错位。
		out = append(out, fmt.Sprintf("arg%d", i), args[i])
		i++
	}
	return out
}

func (l *hclogAdapter) Log(level hclog.Level, msg string, args ...any) {
	var slogLevel slog.Level
	switch level {
	case hclog.Trace, hclog.Debug:
		slogLevel = slog.LevelDebug
	case hclog.Info:
		slogLevel = slog.LevelInfo
	case hclog.Warn:
		slogLevel = slog.LevelWarn
	case hclog.Error:
		slogLevel = slog.LevelError
	default:
		return
	}

	fields := make([]any, 0, 2+len(l.args)+len(args))
	if l.name != "" {
		fields = append(fields, "component", l.name)
	}
	fields = append(fields, l.args...)
	fields = append(fields, normalizeArgs(args)...)
	Logger().Log(context.Background(), slogLevel, msg, fields...)
}

func (l *hclogAdapter) Trace(msg string, args ...any) { l.Log(hclog.Trace, msg, args...) }
func (l *hclogAdapter) Debug(msg string, args ...any) { l.Log(hclog.Debug, msg, args...) }
func (l *hclogAdapter) Info(msg string, args ...any)  { l.Log(hclog.Info, msg, args...) }
func (l *hclogAdapter) Warn(msg string, args ...any)  { l.Log(hclog.Warn, msg, args...) }
func (l *hclogAdapter) Error(msg string, args ...any) { l.Log(hclog.Error, msg, args...) }

func (l *hclogAdapter) enabled(level slog.Level) bool {
	return Logger().Enabled(context.Background(), level)
}

func (l *hclogAdapter) IsTrace() bool { return l.enabled(slog.LevelDebug) }
func (l *hclogAdapter) IsDebug() bool { return l.enabled(slog.LevelDebug) }
func (l *hclogAdapter) IsInfo() bool  { return l.enabled(slog.LevelInfo) }
func (l *hclogAdapter) IsWarn() bool  { return l.enabled(slog.LevelWarn) }
func (l *hclogAdapter) IsError() bool { return l.enabled(slog.LevelError) }

func (l *hclogAdapter) ImpliedArgs() []any {
	return append([]any(nil), l.args...)
}

func (l *hclogAdapter) With(args ...any) hclog.Logger {
	combined := make([]any, 0, len(l.args)+len(args))
	combined = append(combined, l.args...)
	combined = append(combined, normalizeArgs(args)...)
	return &hclogAdapter{name: l.name, args: combined}
}

func (l *hclogAdapter) Name() string { return l.name }

func (l *hclogAdapter) Named(name string) hclog.Logger {
	next := name
	if l.name != "" && name != "" {
		next = l.name + "." + name
	} else if name == "" {
		next = l.name
	}
	return &hclogAdapter{name: next, args: append([]any(nil), l.args...)}
}

func (l *hclogAdapter) ResetNamed(name string) hclog.Logger {
	return &hclogAdapter{name: name, args: append([]any(nil), l.args...)}
}

// SetLevel 是空操作：日志级别由 ggl 全局配置管理，避免各个适配器各说各话。
func (l *hclogAdapter) SetLevel(hclog.Level) {}

// GetLevel 尽量把当前全局阈值映射为 hclog 级别，供只认识 hclog 的库判断。
func (l *hclogAdapter) GetLevel() hclog.Level {
	switch {
	case l.enabled(slog.LevelDebug):
		return hclog.Debug
	case l.enabled(slog.LevelInfo):
		return hclog.Info
	case l.enabled(slog.LevelWarn):
		return hclog.Warn
	case l.enabled(slog.LevelError):
		return hclog.Error
	default:
		return hclog.Off
	}
}

func (l *hclogAdapter) StandardLogger(opts *hclog.StandardLoggerOptions) *log.Logger {
	return log.New(l.StandardWriter(opts), "", 0)
}

func (l *hclogAdapter) StandardWriter(opts *hclog.StandardLoggerOptions) io.Writer {
	if opts == nil {
		opts = &hclog.StandardLoggerOptions{}
	}
	return &standardWriter{logger: l, opts: *opts}
}

type standardWriter struct {
	logger hclog.Logger
	opts   hclog.StandardLoggerOptions
	mu     sync.Mutex
	buf    string
}

func (w *standardWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.buf += string(p)
	for {
		idx := strings.IndexByte(w.buf, '\n')
		if idx < 0 {
			break
		}
		line := strings.TrimSpace(w.buf[:idx])
		w.buf = w.buf[idx+1:]
		if line != "" {
			w.logger.Log(w.levelFor(line), line)
		}
	}
	return len(p), nil
}

func (w *standardWriter) levelFor(line string) hclog.Level {
	if w.opts.ForceLevel != hclog.NoLevel {
		return w.opts.ForceLevel
	}
	if !w.opts.InferLevels && !w.opts.InferLevelsWithTimestamp {
		return hclog.Info
	}
	upper := strings.ToUpper(line)
	for _, candidate := range []struct {
		marker string
		level  hclog.Level
	}{
		{"[TRACE]", hclog.Trace},
		{"[DEBUG]", hclog.Debug},
		{"[INFO]", hclog.Info},
		{"[WARN]", hclog.Warn},
		{"[ERROR]", hclog.Error},
		{"[ERR]", hclog.Error},
	} {
		if strings.Contains(upper, candidate.marker) {
			return candidate.level
		}
	}
	return hclog.Info
}
