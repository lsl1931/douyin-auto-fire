# 本机开一条 SSH 隧道看服务器上的续火花面板（面板只监听服务器 127.0.0.1）。
# 用法：pwsh -File deploy\panel-tunnel.ps1        （Ctrl+C 结束隧道）
param(
    [int]$Port = 8799,
    [string]$Key = "$HOME\.ssh\wb2api_server",
    [string]$Server = "root@8.218.65.46",
    [int]$SshPort = 223
)

Write-Host "面板地址: http://127.0.0.1:$Port  (Ctrl+C 关闭隧道)" -ForegroundColor Cyan
& ssh -i $Key -p $SshPort -o ExitOnForwardFailure=yes -N -L "$($Port):127.0.0.1:$($Port)" $Server
