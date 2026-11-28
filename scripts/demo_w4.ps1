# ClassLive W4 一键彩排（Windows PowerShell）
# 主题：多题型落地（single / multi / fill）+ 20 学生 3 秒答完 + 浏览器桥（可选）
# 用法：
#   powershell -ExecutionPolicy Bypass -File scripts\demo_w4.ps1 -Students 20
#   powershell -ExecutionPolicy Bypass -File scripts\demo_w4.ps1 -Students 20 -WithBridge
#   powershell -ExecutionPolicy Bypass -File scripts\demo_w4.ps1 -SkipServer -SkipLayout
#
# 启动顺序：服务端 -> 老师端 -> 控制面板 -> 学生端 -> 20 个模拟学生 ->（可选）浏览器桥 -> 平铺
# 模拟学生直接由本脚本拉起（auto 策略 + 0.4~1.6s 延迟），不依赖面板按钮，
# 保证「老师发题后 ≤3s 内 STATS.submitted=20」这一条可以无人值守复现。

param(
    [int]$Students = 20,
    [switch]$SkipServer,
    [switch]$SkipLayout,
    [switch]$WithBridge
)

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
$python = "python"

Write-Host "ClassLive W4 彩排，工作目录：$root"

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

Write-Host "拉起 $Students 个模拟学生（auto 策略，错峰提交）..."
for ($i = 1; $i -le $Students; $i++) {
    $id = "sim{0:D2}" -f $i
    $delay = [math]::Round(0.4 + 0.06 * $i, 2)
    $stateDir = Join-Path $root "data\sim\$id"
    $logFile = Join-Path $root "data\sim\$id.log"
    Start-Process -FilePath $python -ArgumentList @(
        "-m", "clients.sim_student",
        "--id", $id,
        "--answer", "random",
        "--submit-policy", "auto",
        "--submit-after", "$delay",
        "--state-dir", $stateDir,
        "--log-file", $logFile
    ) -WorkingDirectory $root -WindowStyle Hidden
}

if ($WithBridge) {
    Start-Process -FilePath $python -ArgumentList "-m", "web.bridge", "--port", "8080" -WorkingDirectory $root
    Start-Sleep -Milliseconds 600
}

if (-not $SkipLayout) {
    Write-Host "平铺窗口..."
    & $python (Join-Path $PSScriptRoot "demo_layout.py")
}

Write-Host ""
Write-Host "W4 彩排顺序（J1~J7）："
Write-Host "  J1 等 20 个模拟学生 JOIN -> 控制面板在线 = 20"
Write-Host "  J2 老师端发 Q4（multi，60s）-> 学生端出现复选框"
Write-Host "  J3 20 人自动提交 -> 发题后 <=3s，STATS.submitted=20；柱高合计 > 20（被选次数）"
Write-Host "  J4 收卷 -> 学生端多键高亮，correct=A,C；老师端「判对 N」与 DB SUM(is_correct) 一致"
Write-Host "  J5 发 Q5（fill）-> 输入 TCP（大小写/空白不同写法）-> 均判对；收卷显示「TCP · 判对 N 人」"
Write-Host "  J6 面板杀 sim18~20 -> 重连 -> 17 -> 20（W3 补交能力不得回退）"
Write-Host "  J7 全程不手点、不改配置，重复 1 次"
if ($WithBridge) {
    Write-Host ""
    Write-Host "浏览器桥已在 8080 端口：打开 http://127.0.0.1:8080/ ，输入昵称即可加入"
    Write-Host "  自检：http://127.0.0.1:8080/healthz"
}
Write-Host ""
Write-Host "对账（可选，另开一个终端）："
Write-Host "  python -c `"import sqlite3;c=sqlite3.connect('data/classlive.db');print(c.execute('SELECT qid,COUNT(*),SUM(is_correct) FROM submissions GROUP BY qid').fetchall())`""
Write-Host "  python -c `"import sqlite3;c=sqlite3.connect('data/classlive.db');print(c.execute('SELECT room_id,qid,student_id,COUNT(*) c FROM submissions GROUP BY 1,2,3 HAVING c>1').fetchall())`""
Write-Host ""
Write-Host "完成。关闭：手动关闭各窗口，或 Stop-Process -Name python"
