# ClassLive W3 四窗口演示（Windows PowerShell）
# 主题：断线补交（杀 3 个学生 -> 重连 -> submitted 17 -> 20）
# 用法：powershell -ExecutionPolicy Bypass -File scripts\demo_w3.ps1
#      powershell -ExecutionPolicy Bypass -File scripts\demo_w3.ps1 -SkipServer
#
# 启动顺序：服务端 -> 老师端 -> 控制面板 -> 学生端 -> 平铺
# 说明：20 个模拟学生由控制面板的「启动 20 个学生」按钮拉起，本脚本不自动启动模拟器。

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
Write-Host "W3 演示顺序（断线补交）："
Write-Host "  1. 老师端点「开始答题」发题（20 个学生出现题干/选项）"
Write-Host "  2. 控制面板：启动 20 个学生（sim18~20 已选未交，草稿落盘）"
Write-Host "  3. 全部提交 -> 面板 submitted 应为 17 / 20"
Write-Host "  4. 杀掉 3 个（提交前）-> 在线 20 -> 17"
Write-Host "  5. 重连 3 个 -> 面板出现「补交成功 +3」，submitted 17 -> 20"
Write-Host "  6. 重复提交演示 -> 提交数不变，去重命中 +2"
Write-Host "  7. 收卷 -> final_counts 各档之和 = 20"
Write-Host ""
Write-Host "补充验证（M3-B，不重复计票）："
Write-Host "  全部提交后点「杀已交 3 个（提交后）」-> 重连 3 个 -> submitted 仍 20"
Write-Host ""
Write-Host "对账（可选，另开一个终端）："
Write-Host "  python -c `"import sqlite3;c=sqlite3.connect('data/classlive.db');print(c.execute('SELECT qid,COUNT(*) FROM submissions GROUP BY qid').fetchall())`""
Write-Host ""
Write-Host "完成。关闭：手动关闭各窗口，或 Stop-Process -Name python"
