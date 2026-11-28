# ClassLive W2 四窗口演示（Windows PowerShell）
# 用法：powershell -ExecutionPolicy Bypass -File scripts\demo_w2.ps1
#      powershell -ExecutionPolicy Bypass -File scripts\demo_w2.ps1 -SkipServer
#
# 启动顺序：服务端 -> 老师端 -> 控制面板 -> 学生端 -> 平铺
# 说明：20 个模拟学生由控制面板的「1 启动 20」按钮拉起，本脚本不自动启动模拟器。

param(
    [switch]$SkipServer
)

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
$python = "python"

Write-Host "ClassLive 工作目录：$root"

if (-not $SkipServer) {
    Start-Process -FilePath $python -ArgumentList "-m", "server.main" -WorkingDirectory $root
    Start-Sleep -Milliseconds 1200
} else {
    Write-Host "跳过服务端启动（假设 9000 端口已有服务端在运行）"
}

Start-Process -FilePath $python -ArgumentList "-m", "clients.teacher_app" -WorkingDirectory $root
Start-Sleep -Milliseconds 800

Start-Process -FilePath $python -ArgumentList "-m", "demo.control_panel" -WorkingDirectory $root
Start-Sleep -Milliseconds 800

Start-Process -FilePath $python -ArgumentList "-m", "clients.student_app" -WorkingDirectory $root
Start-Sleep -Milliseconds 800

Write-Host "平铺窗口..."
& $python (Join-Path $PSScriptRoot "demo_layout.py")

Write-Host ""
Write-Host "演示顺序："
Write-Host "  1. 老师端点「开始答题」发题（学生端出现题干/选项）"
Write-Host "  2. 控制面板依次点击：1 启动 20 -> 2 全部提交 -> 3 杀掉 3 -> 4 重连 3 -> 5 重复提交演示 -> 6 收卷"
Write-Host "  3. 老师端柱状图随 STATS 刷新，收卷后正确项高亮"
Write-Host ""
Write-Host "完成。关闭：手动关闭各窗口，或 Stop-Process -Name python"
