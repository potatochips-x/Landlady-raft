# 真实三节点冒烟测试（Windows PowerShell 7+）。
# 用法：在仓库根目录执行 .\scripts\smoke.ps1
$ErrorActionPreference = 'Stop'

$repoRoot = Split-Path -Parent $PSScriptRoot
Push-Location $repoRoot
try {
    if (-not (Get-Command go -ErrorAction SilentlyContinue)) {
        Write-Error '找不到 go 命令。请安装 Go 1.23 或更高版本，并把 Go 的 bin 目录加入 PATH。'
        exit 1
    }

    Write-Host '正在运行真实三节点测试：编译临时二进制、选主、故障切换、快照、健康检查、成员变更……'
    & go test -count=1 -tags=e2e ./tests/e2e -run '^TestRealThreeNodeCluster$' -v -timeout 2m
    if ($LASTEXITCODE -ne 0) {
        exit $LASTEXITCODE
    }
    Write-Host '真实三节点冒烟测试通过。'
}
finally {
    Pop-Location
}
