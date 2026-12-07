# ClassLive W5 一键彩排（Windows PowerShell）
# 主题：收尾 + 答辩（20 模拟学生 + N 个浏览器学生 + 桥 + 可选重启演示）
# 用法：
#   powershell -ExecutionPolicy Bypass -File scripts\demo_w5.ps1
#   powershell -ExecutionPolicy Bypass -File scripts\demo_w5.ps1 -BrowserTabs -Browsers 5
#   powershell -ExecutionPolicy Bypass -File scripts\demo_w5.ps1 -SkipServer -SkipLayout
#   powershell -ExecutionPolicy Bypass -File scripts\demo_w5.ps1 -RestartDemo
#
# 启动顺序：服务端 -> 老师端 -> 控制面板 -> 学生端 -> 20 模拟学生 -> 浏览器桥 -> 浏览器页
#
# 浏览器有两种开法（v1.26）：
#   默认            ：开 $Browsers 个独立 user-data-dir 窗口，各自 sid，互不影响（兼容旧现场脚本）。
#   -BrowserTabs    ：只开 1 个窗口 + $Browsers 个标签页。v1.26 起服务端按「Cookie 会话 + 标签页 id」
#                     派生学生会话，同一浏览器的不同标签页就是不同学生；刷新仍复用原身份。
#                     比多 profile 更省磁盘、也不用等 Chromium 首次初始化。
# 答案产生：模拟学生 auto 策略（0.4~1.6s 错峰），20 人可在发题后 3s 内交完。

param(
    [int]$Students = 20,
    [int]$Browsers = 5,
    [int]$BridgePort = 8080,
    [switch]$BrowserTabs,
    [switch]$SkipServer,
    [switch]$SkipLayout,
    [switch]$SkipBridge,
    [switch]$SkipBrowsers,
    [switch]$RestartDemo
)

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
$python = "python"
$serverPid = $null

Write-Host "ClassLive W5 彩排，工作目录：$root"

if (-not $SkipServer) {
    $serverProc = Start-Process -FilePath $python -ArgumentList "-m", "server.main" -WorkingDirectory $root -PassThru
    $serverPid = $serverProc.Id
    Start-Sleep -Milliseconds 1200
    Write-Host "服务端已启动 pid=$serverPid（重启演示需要用它）"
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

if (-not $SkipBridge) {
    Start-Process -FilePath $python -ArgumentList "-m", "web.bridge", "--port", "$BridgePort" -WorkingDirectory $root
    Start-Sleep -Milliseconds 600
    Write-Host "浏览器桥：http://127.0.0.1:$BridgePort/ （健康检查 /healthz）"
} else {
    Write-Host "跳过桥启动（假设 $BridgePort 端口已有桥在运行）"
}

if (-not $SkipBrowsers -and -not $SkipBridge) {
    $pageUrl = "http://127.0.0.1:$BridgePort/"
    $browserExe = $null
    foreach ($candidate in @(
        "$env:ProgramFiles\Google\Chrome\Application\chrome.exe",
        "${env:ProgramFiles(x86)}\Google\Chrome\Application\chrome.exe",
        "$env:LOCALAPPDATA\Google\Chrome\Application\chrome.exe",
        "$env:ProgramFiles\Microsoft\Edge\Application\msedge.exe",
        "${env:ProgramFiles(x86)}\Microsoft\Edge\Application\msedge.exe"
    )) {
        if (Test-Path $candidate) { $browserExe = $candidate; break }
    }

    if ($null -eq $browserExe) {
        if ($BrowserTabs) {
            Write-Warning "未找到 Chrome/Edge，跳过自动开页；请手工打开浏览器后在 $pageUrl 按 Ctrl+T 开 $Browsers 个标签页"
        } else {
            Write-Warning "未找到 Chrome/Edge，跳过自动打开页面；请手工打开 $Browsers 个无痕窗口访问 $pageUrl"
        }
    } elseif ($BrowserTabs) {
        # v1.26：同一浏览器的不同标签页已是不同学生，所以一个窗口 + N 个标签页就够，
        # 不必再准备 N 份 user-data-dir（省磁盘、省 Chromium 首次初始化时间）。
        # 一个窗口单独 profile，避免和老师自己常用的浏览器窗口混在一起。
        $tabProfile = Join-Path $root "data\webprofiles\w5-tabs"
        $tabCount = [math]::Max(1, $Browsers)
        # 标签条大约每个 240px，窗口宽按数量放大，最高 1800 免得超出屏幕。
        $tabWindowWidth = [math]::Min(240 * $tabCount + 80, 1800)
        $tabArgs = @(
            "--user-data-dir=$tabProfile",
            "--new-window",
            "--no-first-run",
            "--no-default-browser-check",
            "--window-size=${tabWindowWidth},900"
        )
        # 一次传入 N 个 URL：Chromium 会把它们开成同一个新窗口里的 N 个标签页。
        for ($i = 1; $i -le $tabCount; $i++) { $tabArgs += $pageUrl }
        Write-Host "单窗口打开 $tabCount 个标签页（v1.26：每标签页一名学生，刷新仍复用原会话）..."
        Start-Process -FilePath $browserExe -ArgumentList $tabArgs
        Write-Host "窄屏验收（J10）：把其中一个标签页拖出成独立窗口，再 F12 -> Ctrl+Shift+M 切到 375px"
    } else {
        Write-Host "打开 $Browsers 个独立浏览器窗口（每个窗口独立 cookie）..."
        for ($i = 1; $i -le $Browsers; $i++) {
            $profile = Join-Path $root "data\webprofiles\w5-$i"
            Start-Process -FilePath $browserExe -ArgumentList @(
                "--user-data-dir=$profile",
                "--new-window",
                "--no-first-run",
                "--window-size=430,900",
                $pageUrl
            )
            Start-Sleep -Milliseconds 300
        }
        Write-Host "窄屏验收（J10）：任一窗口按 F12 -> Ctrl+Shift+M 切到 375px"
    }
}

if (-not $SkipLayout) {
    Write-Host "平铺窗口..."
    & $python (Join-Path $PSScriptRoot "demo_layout.py")
}

Write-Host ""
Write-Host "W5 现场顺序（J1~J10 / RS1~RS6）："
Write-Host "  J1  浏览器点加入 -> 老师端在线 +1"
Write-Host "  J2  单选选 A 提交 -> 已计票；按钮禁用；submitted +1"
Write-Host "  J3  多选选 2 项 -> 按钮变「确认提交 2 项」；total=2、submitted=1"
Write-Host "  J4  填空 40 字截断；空串回 1007，按钮恢复可点"
Write-Host "  J5  发题后刷新 -> 题干/选项/倒计时恢复；无需再点加入"
Write-Host "  J6  提交后立刻刷新 -> RESYNC ->「已计过一次」；pending 清除；DB 仍 1 行"
Write-Host "  J7  收卷后再提交 ->「本题已收卷」；按钮禁用；pending 清除；服务端 1004"
Write-Host "  J8  收卷 -> 多选 A、C 高亮；填空显示标准答案"
Write-Host "  J9  杀桥进程后重启桥 -> 页面自动重连并自动 JOIN；提交仍 ACK"
Write-Host "  J10 375px -> 单列不溢出、字号 >=16、按钮可点、无横向滚动"
Write-Host "  RS1 启动日志 RESTORE ... max_seq=N"
Write-Host "  RS2 20 人提交后重启服务端 -> submitted 仍 20、DB 行数不变"
Write-Host "  RS3 重启后学生重连 + RESYNC -> my_submission 非空"
Write-Host "  RS4 重启后发下一题 -> seq > N，无重复行"
Write-Host "  RS5 LIVE 未过期时重启 -> 剩余倒计时连续"
Write-Host "  RS6 LIVE 已过期时重启 -> CLOSED + 日志 restart_expired"
if ($BrowserTabs) {
    Write-Host ""
    Write-Host "本场为 -BrowserTabs 模式：每个标签页 = 一名学生（老师端在线人数跟着涨）；"
    Write-Host "同一标签页 F5 仍复用原会话（J5/J6 就靠这个），拖到新窗口也不改变身份。"
}

if ($RestartDemo) {
    if ($null -eq $serverPid) {
        Write-Warning "-RestartDemo 需要本脚本自己启动服务端（不要与 -SkipServer 同时使用）"
    } else {
        Write-Host ""
        Read-Host "先完成 RS2 前的 20 人提交，然后按回车 -> 杀服务端并重启"
        Stop-Process -Id $serverPid -Force
        Write-Host "已杀服务端 pid=$serverPid；等待 2s 后重启..."
        Start-Sleep -Seconds 2
        $serverProc = Start-Process -FilePath $python -ArgumentList "-m", "server.main" -WorkingDirectory $root -PassThru
        $serverPid = $serverProc.Id
        Start-Sleep -Milliseconds 1200
        Write-Host "服务端已重启 pid=$serverPid；观察启动日志中的 RESTORE 行"
        Write-Host "对账：python scripts/export_csv.py --db data/classlive.db --room demo-room --config config.json --out reports/"
    }
}

Write-Host ""
Write-Host "对账（可选，另开终端）："
Write-Host "  python scripts/export_csv.py --db data/classlive.db --room demo-room --config config.json --out reports/"
Write-Host "  python -c `"import sqlite3;c=sqlite3.connect('data/classlive.db');print(c.execute('SELECT qid,COUNT(*),SUM(is_correct) FROM submissions GROUP BY qid').fetchall())`""
Write-Host "  python -c `"import sqlite3;c=sqlite3.connect('data/classlive.db');print(c.execute('SELECT room_id,qid,student_id,COUNT(*) c FROM submissions GROUP BY 1,2,3 HAVING c>1').fetchall())`""
Write-Host "  python -c `"import sqlite3;c=sqlite3.connect('data/classlive.db');print(c.execute('SELECT id,qid,kind,student_id FROM events ORDER BY id DESC LIMIT 10').fetchall())`""
Write-Host ""
Write-Host "完成。关闭：手动关闭各窗口，或 Stop-Process -Name python"
