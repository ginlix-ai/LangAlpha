# Checks what keeps this PC connected and puts it right, in a window, for whoever
# opens it: from the Start menu, the app's link or the notice. Any web page can
# open the link, so nothing in it is read, and a switch here only does less.
param([switch]$Check, [switch]$Start, [switch]$Quiet, [switch]$Pause)
$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'
# include windows_common.ps1
$env:WSL_UTF8 = '1'
$env:WSLENV = 'LANGALPHA_RUN/u'
# Asked through the environment there is no console to set.
try { [Console]::OutputEncoding = [Text.Encoding]::UTF8 } catch { }
$again = if ($app) { Say 'try again' '重试' } else { Say 'open this again' '再次打开本程序' }
$busy = Say "$product is being set up, fixed or removed in another window. Finish there first." "$product 正在另一个窗口中安装、修复或移除。请先在那里完成。"

# What the setup connected here and Windows still has, once for each login. Ours
# only while it is connected: once disconnected it stays, but nothing holds it.
function Get-Kept {
  $held = @(Get-Content -LiteralPath "$folder\tasks" -ErrorAction SilentlyContinue)
  $own = Get-Own | Where-Object { $held -contains $_.Id }
  $own
  Get-Content -LiteralPath "$folder\connected" -ErrorAction SilentlyContinue | ForEach-Object {
    $id, $login = $_ -split ' ', 2
    Get-Linux | Where-Object { $_.Id -eq $id -and $id -ne $own.Id } | ForEach-Object { $_.Login = $login; $_ }
  }
}

# By its setting, as one turned off while it runs still says it is running, and
# by what it runs, as the environment can have a new name.
function Test-Automatic($linux) {
  $task = Get-Keeper $linux.Id
  [bool]$task.Settings.Enabled -and $task.Actions[0].Arguments -eq (Get-Hold $linux)
}

# For the app, about the environment it asks through, which its task holds open
# meanwhile. -Start turns it on, and stops or starts nothing else: the agent can
# be at work here.
if ($Check -or $Start) {
  $linux = Get-Kept | Where-Object { $_.Name -eq $env:LANGALPHA_LINUX } | Select-Object -First 1
  if (-not $linux) { return }
  $on = (Test-Automatic $linux) -and (Get-Keeper $linux.Id).State -eq 'Running'
  if ($Start -and -not $on) {
    $lock = [IO.File]::Open("$folder\lock", 'OpenOrCreate', 'ReadWrite', 'None')
    $on = Register-Keeper $linux
    $lock.Dispose()
  }
  if ($on) { 'start=on' } else { 'start=off' }
  return
}

# For the task, before each try to hold it open: 3 where it does not start in
# time. That is said once until it has started again, and only after a minute and
# a half: a PC still starting, or WSL updating itself, comes back before. A first
# try long ago, as before the PC was off, starts the count anew.
if ($Quiet) {
  $own = Get-Own
  if ($own -and (Test-Starts $own)) { Get-ChildItem -LiteralPath $folder -Filter outage.* | Remove-Item; exit 0 }
  if (Test-Path -LiteralPath "$folder\outage.told") { exit 3 }
  $seen = Get-Item -LiteralPath "$folder\outage.seen" -ErrorAction SilentlyContinue |
    Where-Object { $_.LastWriteTime -gt (Get-Date).AddMinutes(-10) }
  if (-not $seen) { Set-Content -LiteralPath "$folder\outage.seen" '' }
  if (-not $seen -or $seen.LastWriteTime -gt (Get-Date).AddSeconds(-90)) { exit 3 }
  $null = [Windows.UI.Notifications.ToastNotificationManager, Windows.UI.Notifications, ContentType = WindowsRuntime]
  $null = [Windows.Data.Xml.Dom.XmlDocument, Windows.Data.Xml.Dom, ContentType = WindowsRuntime]
  $lines = (Say "$product is offline on this PC" "$product 在这台电脑上已离线"),
    (Say 'Its Linux environment did not start. Click to fix it.' '它的 Linux 环境没有启动。点击修复。')
  $lines = $lines | ForEach-Object { "<text>$([Security.SecurityElement]::Escape($_))</text>" }
  $toast = New-Object Windows.Data.Xml.Dom.XmlDocument
  $toast.LoadXml("<toast activationType='protocol' launch='${key}:notice'><visual><binding template='ToastGeneric'>$lines</binding></visual></toast>")
  [Windows.UI.Notifications.ToastNotificationManager]::CreateToastNotifier($key).Show((New-Object Windows.UI.Notifications.ToastNotification $toast))
  Set-Content -LiteralPath "$folder\outage.told" ''
  Start-Sleep 1
  exit 3
}

# Until the next fix or setup. A distribution of the person's own runs on, with
# the helper in it off, as it would start with it again: so one that is stopped
# is started for it.
if ($Pause) {
  $lock = $null
  try {
    try { $lock = [IO.File]::Open("$folder\lock", 'OpenOrCreate', 'ReadWrite', 'None') } catch { throw $busy }
    $own = Get-Own
    foreach ($linux in @(Get-Kept)) {
      Get-Keeper $linux.Id | ForEach-Object { Stop-Keeper $_ }
      if ($own -and $linux.Id -eq $own.Id) {
        if (-not (Test-Wsl "--terminate $($linux.Name)" 30)) { throw (Say "$($linux.Name) did not stop. Restart the PC, then $again." "$($linux.Name) 没有停止。请重启电脑，然后$again。") }
      } else {
        Invoke-Linux $linux.Name $linux.Login "systemctl --user disable --quiet --now langalpha-helper-$deployment || systemctl --user disable --quiet --now langalpha-helper@$deployment" 2>$null | Out-Null
        if ($LASTEXITCODE) { throw (Say "The helper in $($linux.Name) did not stop." "$($linux.Name) 中的助手没有停止。") }
      }
    }
    Set-Content -LiteralPath "$folder\paused" ''
    Write-Result ok
  } catch { Write-Result failed $_.Exception.Message }
  finally { if ($lock) { $lock.Dispose() } }
  return
}

function Start-Step($name) { Write-Host "  $name... " -NoNewline }
function Stop-Step($said) { Write-Host $said -ForegroundColor Green }
# Ends the step with what the person can do. -Renew: that takes a new command.
$renew = $false
function Stop-Here($why, [switch]$Renew) { if ($Renew) { $script:renew = $true }; throw $why }

# Says how the helper stands, after it has had time to connect and one restart:
# connected, fixed, renew (it has no pairing the server takes, or is not whole),
# or offline with the names of doctor's checks that failed. Those of parts the
# connection does not need are left to the app's own check.
$helper = @'
name=DEPLOYMENT
root="$HOME/.langalpha/helpers/$name"
state="$root/state/state"
unit="langalpha-helper-$name"
program="$root/current/langalpha-helper"
if [ -e "$root/package-id" ]; then unit="langalpha-helper@$name" program=/usr/lib/langalpha/langalpha-helper; fi
say() { echo "$@"; exit 0; }
n=0
until systemctl --user show-environment >/dev/null 2>&1; do n=$((n + 1)); [ "$n" -lt 60 ] || say offline services; sleep 0.5; done
record="$root/state/next/paired"
[ -f "$record" ] || record="$root/state/paired"
tunnel=$(grep -s '^tunnel_id=' "$record") || say renew
if grep -q '^removed=[0-9]' "$record" || [ ! -x "$program" ] || ! systemctl --user cat "$unit" >/dev/null 2>&1; then say renew; fi
# As the helper running now wrote it, not one before.
connected() {
  pid=$(systemctl --user show --value -p MainPID "$unit")
  [ "${pid:-0}" != 0 ] && [ "$(grep -cxsF -e "pid=$pid" -e state=connected -e "$tunnel" "$state")" = 3 ]
}
wait_connected() { n=0; until connected; do n=$((n + 1)); [ "$n" -lt 60 ] || return 1; sleep 0.5; done; }
said=connected
if ! systemctl --user is-enabled --quiet "$unit" || ! systemctl --user show --value -p ActiveState "$unit" | grep -q '^activ'; then
  # Not waited for: it starts once the task has given it a session.
  systemctl --user enable --quiet --now --no-block "$unit" || say renew
  said=fixed
fi
if wait_connected; then say "$said"; fi
if [ "$(grep -cxsF -e state=refused -e "$tunnel" "$state")" = 2 ]; then say renew; fi
systemctl --user restart --no-block "$unit" || :
if wait_connected; then say fixed; fi
failed=$("$program" doctor --dir "$root/state" 2>/dev/null | sed -n 's/^✗ \([a-z_]*\) .*/\1/p' | grep -vx -e sftp -e xvfb)
say offline $failed
'@

# Puts one right, or says why not.
function Repair-Linux($linux) {
  $name = $linux.Name
  Start-Step (Say "Linux environment ($name)" "Linux 环境（$name）")
  if (-not (Test-Starts $linux)) {
    if (-not $own -or $linux.Id -ne $own.Id) { Stop-Here (Say "$name did not start. Start it yourself to see why, then $again." "$name 没有启动。请自行启动它查看原因，然后$again。") }
    if (-not (Test-Restarts $linux)) {
      Stop-Here -Renew (Say "It did not start. Restart the PC, then $again. If it still does not start, the app can set up a new one. This one stays, with everything in it." "它没有启动。请重启电脑，然后$again。如果仍然无法启动，应用可以重新设置一个。原来的环境会保留，其中的内容都还在。")
    }
  }
  Stop-Step (Say 'running' '正在运行')

  Start-Step (Say 'Automatic start' '自动启动')
  $on = Test-Automatic $linux
  if (-not $(if ($on) { Start-Keeper $linux } else { Register-Keeper $linux })) {
    Stop-Here (Say "Windows did not start the task that keeps $name running. Restart the PC, then $again." "Windows 没有启动让 $name 保持运行的任务。请重启电脑，然后$again。")
  }
  Stop-Step $(if ($on) { Say 'on' '已开启' } else { Say 'was off, turned back on' '之前已关闭，现已重新开启' })

  Start-Step (Say 'Connection' '连接')
  $said, $failed = "$(Invoke-Linux $name $linux.Login $helper)" -split ' '
  switch ($said) {
    'connected' { Stop-Step (Say 'connected' '已连接') }
    'fixed' { Stop-Step (Say 'was down, connected again' '之前已断开，现已重新连接') }
    'renew' { Stop-Here -Renew (Say "$name needs a new command from the app." "$name 需要从应用中获取一条新命令。") }
    default {
      if ($failed -contains 'clock') { Stop-Here (Say "The clock is wrong. In Windows Settings, Time & language, turn on Set time automatically, then $again." ('时钟不准。请在 Windows 设置的“时间和语言”中打开“自动设置时间”，然后' + "$again。")) }
      if ($failed -contains 'gateway_host_key') { Stop-Here (Say 'Something on this network interferes with the connection. Try another network.' '当前网络干扰了连接。请换一个网络再试。') }
      if ($failed -match '_(gateway|api)$') { Stop-Here (Say "This PC cannot reach $product. Check that it is online, and that no VPN or firewall blocks it." "这台电脑无法连接 $product。请确认它已联网，并且没有被 VPN 或防火墙拦截。") }
      if ($failed -contains 'services') { Stop-Here (Say "The services in $name did not start. Restart the PC, then $again." "$name 中的服务没有启动。请重启电脑，然后$again。") }
      Stop-Here -Renew (Say 'It did not connect. Reconnect it from the app.' '没有连接成功。请在应用中重新连接。')
    }
  }
}

# A pause is the person's to end, and any web page can open the link to this.
if ((Test-Path -LiteralPath "$folder\paused") -and -not $env:LANGALPHA_RESUME) {
  if ($app) { Write-Result paused; return }
  $null = Read-Host (Say "$product is paused on this PC. Press Enter to connect it again, or close this window" "$product 在这台电脑上已暂停。按 Enter 重新连接，或关闭此窗口")
}

$lock = $null
$problems = @()
try {
  try { $lock = [IO.File]::Open("$folder\lock", 'OpenOrCreate', 'ReadWrite', 'None') }
  catch { Stop-Here $busy }
  Write-Host ''
  Write-Host (Say "Checking what $product needs on this PC. This can take a few minutes." "正在检查 $product 在这台电脑上需要的组件，可能需要几分钟。")
  Write-Host ''

  Start-Step (Say 'Windows and WSL' 'Windows 和 WSL')
  if (-not (Test-Wsl '--version' 20)) {
    Stop-Here -Renew (Say "WSL, the part of Windows that runs Linux, is missing or not ready. Restart the PC and $again. If that does not help, set it up again from the app." "WSL（Windows 中运行 Linux 的组件）缺失或尚未就绪。请重启电脑，然后$again。如果仍然不行，请在应用中重新设置。")
  }
  Stop-Step (Say 'ready' '就绪')

  $own = Get-Own
  # Each on its own: one the app no longer has, or that is broken, keeps no other down.
  foreach ($linux in @(Get-Kept)) {
    try { Repair-Linux $linux }
    catch {
      Write-Host ''
      $problems += $_.Exception.Message
    }
  }
  $there = @((Get-Linux).Id)
  $gone = @(Get-Content -LiteralPath "$folder\tasks" -ErrorAction SilentlyContinue | Where-Object { $there -notcontains $_ })
  if ($gone -or -not (Get-Kept)) {
    Stop-Here -Renew (Say 'A Linux environment it was connected through is no longer on this PC. The app can set up a new one.' '之前用于连接的 Linux 环境已不在这台电脑上。应用可以重新设置一个。')
  }
} catch {
  Write-Host ''
  $problems += $_.Exception.Message
} finally {
  # Before the window waits for the person, who may leave it open.
  if ($lock) { $lock.Dispose() }
}
Write-Host ''
if ($problems) { Write-Host ($problems -join "`n") -ForegroundColor Red }
else { Write-Host (Say "This PC is connected to $product." "这台电脑已连接到 $product。") }
Write-Result $(if ($renew) { 'renew' } elseif ($problems) { 'failed' } else { 'ok' }) ($problems -join ' ')
if ([Console]::IsInputRedirected) { return }
if ($renew) {
  $null = Read-Host (Say "Press Enter to open $product, or close this window" "按 Enter 打开 $product，或关闭此窗口")
  Start-Process RECONNECT_URL
} else { $null = Read-Host (Say 'Press Enter to close' '按 Enter 关闭') }
