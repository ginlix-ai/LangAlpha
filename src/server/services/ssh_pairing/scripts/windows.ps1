# Connects this PC. Runs as the person signed in and needs no administrator.
# One block, so a download cut short runs none of it.
& {
$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'
$environment = ENVIRONMENT
$reconnecting = RECONNECTING
# include windows_common.ps1
$saved = @{ WSL_UTF8 = $env:WSL_UTF8; WSLENV = $env:WSLENV; LANGALPHA_RUN = $env:LANGALPHA_RUN }
$savedEncoding = [Console]::OutputEncoding
# What it asks and says in PowerShell is in English, whatever Windows speaks.
$chinese = $app -and $chinese
$again = if ($app) { Say 'try again' '重试' } else { 'run the command again' }
# Ends an unseen run with a question for the app to ask.
function Ask-App($name, $about) { if ($app) { throw "@$name $about" } }

# Why the agent cannot work in one, or nothing.
function Get-Problem($linux) {
  $name = $linux.Name
  if ($linux.Version -ne 2) { return (Say "$name runs on WSL 1, and this needs WSL 2." "$name 使用 WSL 1，这里需要 WSL 2。") }
  Invoke-Linux $name $linux.Login @'
[ "$(id -u)" != 0 ] || exit 3
command -v curl >/dev/null || exit 4
n=0
until systemctl --user show-environment >/dev/null 2>&1; do
  [ "$n" -lt 20 ] && [ -d /run/systemd/system ] || exit 5
  n=$((n + 1)); sleep 0.5
done
'@ | Out-Null
  switch ($LASTEXITCODE) {
    0 { }
    3 { Say "$name signs in as root, and the agent needs a regular user." "$name 以 root 登录，而 Agent 需要普通用户。" }
    4 { Say "$name has no curl." "$name 没有安装 curl。" }
    5 { Say "$name runs without systemd, which keeps the connection up." "$name 没有启用 systemd，无法保持连接。" }
    default { Say "$name did not start." "$name 没有启动。" }
  }
}

# Whether one holds the computer being reconnected, by the pairing its helper
# keeps, for the login it goes by or one connected before that changed.
function Test-Holds($linux) {
  if ($linux.Version -ne 2) { return $false }
  $before = @(Get-Content -LiteralPath "$folder\connected" -ErrorAction SilentlyContinue | Where-Object { $_.StartsWith("$($linux.Id) ") } | ForEach-Object { ($_ -split ' ', 2)[1] })
  $first = $linux.Login
  foreach ($login in @($first) + $before) {
    $linux.Login = $login
    Invoke-Linux $linux.Name $linux.Login ('grep -qsx tunnel_id=' + $reconnecting + ' ~/.langalpha/helpers/' + $deployment + '/state/paired') | Out-Null
    if ($LASTEXITCODE -eq 0) { return $true }
  }
  $linux.Login = $first
  $false
}

function New-Linux {
  # The machine's own processor, which a PowerShell under emulation misreports.
  $arch = (Get-ItemProperty 'HKLM:\SYSTEM\CurrentControlSet\Control\Session Manager\Environment').PROCESSOR_ARCHITECTURE
  $digest = switch ($arch) { 'AMD64' { AMD_DIGEST } 'ARM64' { ARM_DIGEST } }
  if (-not $digest) { throw (Say "$product has no Linux environment for this PC's processor." "$product 没有适用于这台电脑处理器的 Linux 环境。") }
  $parent = if ($env:LANGALPHA_DISK) { "$env:LANGALPHA_DISK\$deployment" } else { $folder }
  $names = @((Get-Linux).Name)
  $name = $environment; $n = 1
  while ($names -contains $name -or (Test-Path -LiteralPath "$parent\$name\ext4.vhdx")) { $n++; $name = "$environment-$n" }
  # Another drive lets every account of the PC write there, which this folder's does not.
  $open = @(@($env:LANGALPHA_DISK, $parent | Where-Object { $_ -and -not (Test-Path -LiteralPath $_) }) + "$parent\$name")[0]
  $disk = (New-Item -ItemType Directory -Force "$parent\$name").FullName
  if ($env:LANGALPHA_DISK) {
    $me = [Security.Principal.WindowsIdentity]::GetCurrent().User.Value
    $null = & icacls.exe $open /inheritance:r /grant:r "*${me}:(OI)(CI)F" '*S-1-5-18:(OI)(CI)F' '*S-1-5-32-544:(OI)(CI)F'
    if ($LASTEXITCODE) { throw "$open could not be closed to the PC's other accounts." }
  }
  $free = ([IO.DriveInfo]$disk).AvailableFreeSpace
  if ($free -lt 6GB) {
    if ($app) { throw (Say "This needs 6 GB free on drive $($disk.Substring(0, 2)). Make room, then try again." "$($disk.Substring(0, 2)) 盘需要 6 GB 可用空间。请腾出空间后重试。") }
    throw "This needs 6 GB free on the drive. To use another one, run `$env:LANGALPHA_DISK = 'D:\$environment' first, then the command again."
  }

  $file = "$disk\download.wsl"
  $mirror = MIRROR
  $valid = { (Test-Path -LiteralPath $file) -and (Get-FileHash -LiteralPath $file -Algorithm SHA256).Hash -eq $digest }
  try {
    Write-Host 'Downloading its Linux environment...'
    Write-Step download
    # As slow as it takes, but not stalled.
    $limits = '--connect-timeout', 10, '--speed-limit', 1024, '--speed-time', 60
    if ($mirror) { & curl.exe -q -f -L --proto '=https' @limits --progress-bar -o $file "$mirror/$digest.wsl" }
    if (-not (& $valid)) {
      # On its input, as the address holds the code and a process's arguments are
      # logged. The first line takes the mark PowerShell may put before the text.
      '#', DOWNLOAD_CONFIG | & curl.exe -q -f @limits --progress-bar -H "X-Helper-Digest: $digest" -o $file -K -
    }
    if (-not (& $valid)) { throw (Say "The download failed. Check the network, then $again." "下载失败。请检查网络，然后$again。") }

    Write-Host "Setting up $name..."
    Write-Step linux
    Set-Content -LiteralPath "$folder\environment" (@(Get-Records) + $disk) -Encoding UTF8
    # With the first environment on a PC, WSL opens a welcome window over whatever
    # the person is doing. This is its own mark for having shown it.
    if (-not (Get-Linux)) {
      if (-not (Test-Path "$registry\Lxss")) { $null = New-Item "$registry\Lxss" }
      Set-ItemProperty "$registry\Lxss" OOBEComplete 1 -Type DWord
    }
    $said = & wsl.exe --import $name $disk $file --version 2
  } finally { Remove-Item -LiteralPath $file -ErrorAction SilentlyContinue }
  $own = Get-Own
  if ($LASTEXITCODE -or $own.Disk -ne $disk) { throw (Say "Windows could not add the environment. $said" "Windows 无法添加该环境。$said") }
  Set-Content -LiteralPath "$folder\environment" (Get-Added).Id
  Register-Programs $own
  $own
}

# What the person finds on the PC afterwards: the uninstaller under Installed
# apps, the fix in the Start menu and behind a link the app and the notice open,
# and the workspaces of our environment. All for this account alone.
function Register-Programs($own) {
  # With the mark Windows PowerShell needs to read them as UTF-8.
  $utf8 = New-Object Text.UTF8Encoding $true
  [IO.File]::WriteAllText("$folder\uninstall.ps1", UNINSTALLER, $utf8)
  [IO.File]::WriteAllText("$folder\fix.ps1", FIXER, $utf8)
  # By which the desktop app finds the folder of the server it is for.
  Set-Content -LiteralPath "$folder\server" SERVER
  $powershell = "$env:SystemRoot\System32\WindowsPowerShell\v1.0\powershell.exe"
  $run = '-NoProfile -ExecutionPolicy Bypass -File'
  $fix = "Fix $product"

  $entry = "$registry\Uninstall\$key"
  $null = New-Item $entry -Force
  @{ DisplayName = "$product on this PC"; Publisher = $product; UninstallString = "powershell.exe $run `"$folder\uninstall.ps1`""; InstallLocation = $folder; URLInfoAbout = SERVER }.GetEnumerator() |
    ForEach-Object { Set-ItemProperty $entry $_.Key $_.Value }
  Set-ItemProperty $entry NoModify 1 -Type DWord
  Set-ItemProperty $entry NoRepair 1 -Type DWord

  # Without %1, as any web page can open it: what the link says is never passed on.
  $null = New-Item "$classes\$key\shell\open\command" -Force
  Set-ItemProperty "$classes\$key" '(default)' "URL:$fix"
  Set-ItemProperty "$classes\$key" 'URL Protocol' ''
  # What a browser calls it when it asks whether to open the link.
  Set-ItemProperty "$classes\$key\shell\open" FriendlyAppName $fix
  Set-ItemProperty "$classes\$key\shell\open\command" '(default)' "`"$powershell`" $run `"$folder\fix.ps1`""
  $null = New-Item "$classes\AppUserModelId\$key" -Force
  Set-ItemProperty "$classes\AppUserModelId\$key" DisplayName $product

  # Made anew, as a name can have changed. Another server's of the same name stays.
  Get-Content -LiteralPath "$folder\shortcut" -Encoding UTF8 -ErrorAction SilentlyContinue |
    ForEach-Object { Remove-Item -LiteralPath $_ -ErrorAction SilentlyContinue }
  $menu = [Environment]::GetFolderPath('Programs')
  $title = $fix -replace '[\\/:*?"<>|]', ' '
  $name = $title; $n = 1
  while (Test-Path -LiteralPath "$menu\$name.lnk") { $n++; $name = "$title $n" }
  $links = @(, @("$menu\$name.lnk", $powershell, "$run `"$folder\fix.ps1`""))
  if ($own) { $links += , @("$menu\$($own.Name) workspaces.lnk", "\\wsl$\$($own.Name)\home\agent\langalpha", '') }
  Set-Content -LiteralPath "$folder\shortcut" ($links | ForEach-Object { $_[0] }) -Encoding UTF8
  $shell = New-Object -ComObject WScript.Shell
  foreach ($made in $links) {
    $link = $shell.CreateShortcut($made[0])
    $link.TargetPath = $made[1]
    $link.Arguments = $made[2]
    $link.Save()
  }
}

function Stop-Unheld($linux) { throw (Say "Windows did not start the task that keeps $($linux.Name) running. Restart the PC, then $again." "Windows 没有启动让 $($linux.Name) 保持运行的任务。请重启电脑，然后$again。") }
function Hold-Linux($linux) { if (-not (Register-Keeper $linux)) { Stop-Unheld $linux } }

function Connect-Linux($linux) {
  $script = @'
# Whether the services of our environment have the session stay-open gives them.
own_session() { [ -S "/run/WSL/$(systemctl show --value -p MainPID "user@$(id -u).service")_interop" ]; }
connect() {
  export LANGALPHA_INSTALLER_CALLER=windows LANGALPHA_PAIR_AGAIN=PAIR_AGAIN
  n=0
  until { systemctl --user show-environment >/dev/null 2>&1 && { [ -z OWN ] || own_session; }; } || [ "$n" = 60 ]; do n=$((n + 1)); sleep 0.5; done
  [ -z OWN ] || own_session || exit 7
  installer=$(curl -q -fsS --retry 3 --retry-connrefused --connect-timeout 10 -K - <<'CONFIG'
CURL_CONFIG
CONFIG
  ) && [ -n "$installer" ] || exit 9
  printf '%s\n' "$installer" | sh
}
connect
'@
  $run = { param($again) Invoke-Linux $linux.Name $linux.Login $script.Replace('PAIR_AGAIN=PAIR_AGAIN', "PAIR_AGAIN=$again").Replace('OWN', $(if ($own -and $linux.Id -eq $own.Id) { 'own' } else { "''" })).Replace('CURL_CONFIG', INSTALLER_CONFIG) | Out-Host }
  & $run $(if ($app -and $env:LANGALPHA_REPLACE) { 'yes' } else { 'no' })
  $kept = switch ($LASTEXITCODE) {
    3 { "$($linux.Name) is already connected as a computer. If $product shows that one offline, use Reconnect there. Connecting it again cuts that computer off." }
    4 { "$($linux.Name) is connected to another $product account. Connecting it here takes that account's computer offline." }
  }
  if ($kept) {
    Ask-App taken $linux.Name
    Write-Host $kept
    if ((Read-Host 'Connect it here instead? [y/N]') -notmatch '^\s*y') { throw 'Left as it was.' }
    & $run yes
  }
  if ($LASTEXITCODE -eq 7) { Stop-Unheld $linux }
  if ($LASTEXITCODE -eq 9) { throw (Say "$($linux.Name) cannot reach $(SERVER). Check this PC's VPN or firewall, then $again." "$($linux.Name) 无法访问 $(SERVER)。请检查这台电脑的 VPN 或防火墙，然后$again。") }
  if ($LASTEXITCODE -and $app) { throw (Say "$product did not connect. Try again." "$product 没有连接成功。请重试。") }
  if ($LASTEXITCODE) { throw "$product did not connect. Run the command again, with a new one from the app if this one is over 15 minutes old." }
  # Whatever fails after this, the PC has the new connection and not one before.
  if ($app) { Write-Host '@paired' }
  # Which computer this is, for the app to know it by where it is down.
  $said = Invoke-Linux $linux.Name $linux.Login "grep -E '^(tunnel_id|fingerprint)=' ~/.langalpha/helpers/$deployment/state/state"
  Set-Content -LiteralPath "$folder\last-seen" (@("id=$($linux.Id)") + $said)
}

$lock = $null
try {
  Write-Step windows
  $env:WSL_UTF8 = '1'
  $env:WSLENV = (@($env:WSLENV, 'LANGALPHA_RUN/u') | Where-Object { $_ }) -join ':'
  [Console]::OutputEncoding = [Text.Encoding]::UTF8

  $version = if (Get-Command wsl.exe -ErrorAction SilentlyContinue) {
    # With nothing to read: where WSL is missing it asks for a key, unseen here.
    "$(& cmd.exe /c 'wsl.exe --version <nul 2>nul')" | Select-String '\d+\.\d+\.\d+' | ForEach-Object { [version]$_.Matches[0].Value }
  }
  $restart = "Restart the PC, then run a new command from $product."
  # The service is there once the PC has restarted with WSL's part of Windows on.
  if (-not $version -or -not (Get-Service vmcompute -ErrorAction SilentlyContinue)) {
    $part = Get-CimInstance Win32_OptionalFeature -Filter "Name = 'VirtualMachinePlatform'"
    if ($version -and $part.InstallState -eq 1) { Ask-App restart; throw "WSL is installed but not ready. $restart" }
    if (-not $env:LANGALPHA_WSL) { Ask-App wsl_missing }
    Write-Host "$product needs WSL, the part of Windows that runs Linux, and this PC does not have it."
    Write-Host 'Windows will ask for your permission to install it. The PC then needs a restart.'
    if (-not $app -and (Read-Host 'Install it now? [Y/n]') -match '^\s*n') { throw 'Left as it was.' }
    try { $setup = Start-Process wsl.exe '--install --no-distribution' -Verb RunAs -Wait -PassThru -WindowStyle $(if ($app) { 'Hidden' } else { 'Normal' }) }
    catch { Ask-App cancelled; throw 'Left as it was.' }
    if ($setup.ExitCode) { throw (Say "Windows could not install WSL. Install the updates in Settings, Windows Update, restart, then $again." 'Windows 无法安装 WSL。请在“设置”的“Windows 更新”中安装更新并重启，然后重试。') }
    Ask-App restart
    Write-Host "WSL is installed. $restart"
    return
  }
  if ($version -lt [version]'0.67.6') { throw (Say "WSL $version is too old. In a terminal, run: wsl --update`nThen $again." "WSL $version 版本过旧。请在终端中运行：wsl --update，然后重试。") }
  # Windows 10 leaves this off until a second restart, and WSL waits for it without end.
  $network = Get-Service hns -ErrorAction SilentlyContinue
  if ($network.StartType -eq 'Disabled') { throw (Say "WSL needs the Windows service Host Network Service, which is turned off on this PC. Turn it on, or ask whoever manages the PC, then $again." "WSL 需要的 Windows 服务 Host Network Service 在这台电脑上已被关闭。请开启它，或联系电脑的管理员，然后重试。") }
  if ($network -and $network.Status -ne 'Running') {
    Write-Host 'Windows will ask for your permission to start the network service WSL uses.'
    try { Start-Process net.exe 'start hns' -Verb RunAs -WindowStyle Hidden -Wait } catch { }
    $network.Refresh()
    if ($network.Status -ne 'Running') { Ask-App restart; throw "WSL is installed but not ready. $restart" }
  }

  $null = New-Item -ItemType Directory -Force $folder
  try { $lock = [IO.File]::Open("$folder\lock", 'OpenOrCreate', 'ReadWrite', 'None') }
  catch { throw (Say "$product is being set up, fixed or removed in another window. Finish there first." "$product 正在另一个窗口中安装、修复或移除。请先在那里完成。") }
  $own = Get-Own
  if ($own) { Set-Content -LiteralPath "$folder\environment" (Get-Added).Id }
  # One that no longer starts is left as it is, and a new one takes its place.
  $broken = if ($own -and -not (Test-Starts $own) -and -not (Test-Restarts $own)) { $own }
  if ($broken) { $own = $null }
  # Not offered: Docker's and others' own, and the environments of every server here.
  $others = Get-ChildItem -LiteralPath (Split-Path $folder) | ForEach-Object { Get-Content -LiteralPath "$($_.FullName)\environment" -ErrorAction SilentlyContinue }
  $linux = @(Get-Linux | Where-Object { $others -notcontains $_.Id -and $others -notcontains $_.Disk -and $_.Name -notmatch '^(docker-desktop|rancher-desktop|podman-)' })
  $new = [pscustomobject]@{ Name = 'new' }
  $choices = @(if ($own) { $own } else { $new }) + $linux
  $held = $null
  if ($reconnecting) {
    $held = @(@($own) + $linux | Where-Object { $_ -and (Test-Holds $_) })
    if ($held) { $choices = $held }
  }
  if ($app) {
    if ($env:LANGALPHA_INTO) { $choices = @($choices | Where-Object { $_.Id -eq $env:LANGALPHA_INTO }) }
    # The person agreed to an environment of the app's, and the computer was in one of theirs.
    elseif ($held -and $held[0].Id -ne $own.Id -and -not $env:LANGALPHA_HELD) { Ask-App held $held[0].Name }
    if (-not $choices) { throw (Say 'That Linux environment is no longer on this PC.' '这个 Linux 环境已不在这台电脑上。') }
    $choices = @($choices[0])
    if ($broken -and $choices -contains $new -and -not $env:LANGALPHA_RENEW) { Ask-App broken $broken.Name }
  }

  Write-Host ''
  Write-Host "This connects the PC to $product at $(SERVER)."
  Write-Host 'Its agent will be able to run commands here, and to read and change your files.'
  Write-Host ''
  if ($broken -and $choices -contains $new) {
    Write-Host "$($broken.Name), its Linux environment, does not start. If you have not restarted the PC since, close this window and do that first."
    Write-Host "A new one can take its place. $($broken.Name) stays on this PC with everything in it, in $($broken.Disk)."
    Write-Host ''
  }
  $said = @($choices | ForEach-Object {
    if ($_ -eq $new) { 'A new Linux environment of its own' }
    elseif ($own -and $_.Id -eq $own.Id) { "$($_.Name), its own Linux environment" }
    else { "$($_.Name), with your tools and projects" }
  })
  if ($choices.Count -eq 1) {
    Write-Host "It works in: $($said[0])"
  } else {
    Write-Host 'Where should it work?'
    for ($i = 0; $i -lt $choices.Count; $i++) {
      Write-Host "  $($i + 1)  $($said[$i])$(if (-not $i) { ' (recommended)' })"
    }
  }
  $target = $null
  while (-not $target) {
    $n = 1
    if ($choices.Count -gt 1) {
      $typed = Read-Host 'Type a number, or press Enter for 1'
      if ($typed.Trim() -and -not ([int]::TryParse($typed, [ref]$n) -and $n -ge 1 -and $n -le $choices.Count)) { continue }
    } elseif (-not $app) {
      $null = Read-Host 'Press Enter to continue, or Ctrl+C to stop'
    }
    $target = $choices[$n - 1]
    if ($target -eq $new) { $own = $target = New-Linux; continue }
    $problem = Get-Problem $target
    if ($problem) {
      if ($choices.Count -eq 1) { throw $problem }
      Write-Host "$problem Nothing in it was changed. Pick another."
      $target = $null
    }
  }

  # From here on something is left running where this ends early, which the
  # desktop app then takes back.
  Write-Step connect
  if ($own -and $target.Id -eq $own.Id) {
    Register-Programs $own
    # Held open first: until then a Windows program its helper starts would run
    # in this session, which can be an administrator's.
    Hold-Linux $target
    Connect-Linux $target
  } else {
    # Kept and listed for removal only once connected: a connection the person
    # chose to leave is not this command's to take away. With its login, as
    # which one it signs in as can change.
    $login = Invoke-Linux $target.Name $target.Login 'id -un'
    if ($LASTEXITCODE -or -not $login) { throw (Say "$($target.Name) did not start." "$($target.Name) 没有启动。") }
    $state = "~/.langalpha/helpers/$deployment/state"
    $first = 'none' -eq (Invoke-Linux $target.Name $login "[ -e $state/paired ] || [ -e $state/next/paired ] || echo none")
    try { Connect-Linux $target }
    catch {
      # The helper is in it by then and would run on, with nothing here to list it.
      if ($first) { $null = Remove-Helper $target.Name $login }
      throw
    }
    $connected = @(Get-Content -LiteralPath "$folder\connected" -ErrorAction SilentlyContinue) + "$($target.Id) $login"
    Set-Content -LiteralPath "$folder\connected" ($connected | Select-Object -Unique)
    Register-Programs $own
    Hold-Linux $target
  }
  Write-Host ''
  Write-Host 'It stays connected while you are signed in to Windows and the PC is awake.'
  if ($own -and $target.Id -eq $own.Id) { Write-Host "Its workspaces: ""$($own.Name) workspaces"" in the Start menu." }
  Write-Host "If it goes offline: ""Fix $product"" in the Start menu."
  Write-Host "To remove it: Settings, Apps, Installed apps, ""$product on this PC""."
  Write-Result ok
} catch {
  $said = $_.Exception.Message
  if ($app -and $said.StartsWith('@')) { Write-Result $said.Substring(1) }
  else { Write-Host $said -ForegroundColor Red; Write-Result failed $said }
} finally {
  foreach ($name in $saved.Keys) { Set-Item "env:$name" $saved[$name] }
  [Console]::OutputEncoding = $savedEncoding
  if ($lock) {
    $lock.Dispose()
    Remove-Item -LiteralPath "$folder\lock" -ErrorAction SilentlyContinue
    foreach ($left in $folder, (Split-Path $folder)) {
      if (-not (Get-ChildItem -LiteralPath $left)) { Remove-Item -LiteralPath $left }
    }
  }
}
}
