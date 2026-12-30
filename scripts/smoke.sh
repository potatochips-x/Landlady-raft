#!/usr/bin/env bash
# 真实三节点冒烟测试（Linux / macOS / Git Bash / WSL）。
# 用法：在仓库根目录执行 bash scripts/smoke.sh
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

if ! command -v go >/dev/null 2>&1; then
    echo '找不到 go 命令。请安装 Go 1.23 或更高版本，并把 Go 的 bin 目录加入 PATH。' >&2
    exit 1
fi

echo '正在运行真实三节点测试：编译临时二进制、选主、故障切换、快照、健康检查、成员变更……'
go test -count=1 -tags=e2e ./tests/e2e -run '^TestRealThreeNodeCluster$' -v -timeout 2m
echo '真实三节点冒烟测试通过。'
