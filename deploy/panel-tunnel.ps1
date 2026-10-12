# 本机开一条 SSH 隧道看服务器上的续火花面板（面板监听服务器 0.0.0.0:8799，
# 安全组收窄到你的 IP；隧道用于安全组没放开时的临时访问）。
# 用法：pwsh -File deploy\panel-tunnel.ps1        （Ctrl+C 结束隧道）
# 主机的地址/密钥在 ~/.ssh/config 的 sh-panel 条目里（2026-09-30 从阿里云 HK 迁到腾讯云后更新）。
param(
    [int]$Port = 8799,
    [string]$HostAlias = "sh-panel"
)

Write-Host "面板地址: http://127.0.0.1:$Port  (Ctrl+C 关闭隧道)" -ForegroundColor Cyan
& ssh -o ExitOnForwardFailure=yes -N -L "$($Port):127.0.0.1:$($Port)" $HostAlias
