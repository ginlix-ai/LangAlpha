# What the setup, fix and uninstall scripts share: this server's names on the PC,
# the environments it runs in, and the task that keeps them open.
$product = PRODUCT
$deployment = DEPLOYMENT
# What the task, the Installed apps entry, the link and the notice go by: not
# the product's name, which can change between two runs of the setup.
$key = KEY
$folder = Join-Path $env:LOCALAPPDATA "langalpha-computers\$deployment"
$registry = 'HKCU:\Software\Microsoft\Windows\CurrentVersion'
$classes = 'HKCU:\Software\Classes'

# The desktop app runs these unseen, with its language in this. Nothing then
# waits for an answer: a question ends the run with its name, the app asks it,
# and runs this again with the answer. It reads the lines that start with @.
$app = $env:LANGALPHA_APP
$chinese = "$(if ($app) { $app } else { (Get-UICulture).Name })" -like 'zh*'

function Say($english, $inChinese) { if ($chinese) { $inChinese } else { $english } }
function Write-Step($name) { if ($app) { Write-Host "@step $name" } }
function Write-Result($name, $said) { if ($app) { Write-Host ("@result $name $said" -replace '\s+', ' ').Trim() } }

function Get-Linux {
  Get-ChildItem "$registry\Lxss" -ErrorAction SilentlyContinue | Get-ItemProperty |
    Where-Object { $_.DistributionName -and $_.State -eq 1 } |
    ForEach-Object { [pscustomobject]@{ Id = $_.PSChildName; Name = $_.DistributionName; Version = $_.Version; Disk = $_.BasePath -replace '^\\\\\?\\'; Login = '' } }
}

# The environments the setup added here, oldest first. Each is recorded by its
# registry id, which outlives a move where a name may pass to another, or by its
# disk's folder until Windows has given it one.
function Get-Records { Get-Content -LiteralPath "$folder\environment" -ErrorAction SilentlyContinue }
function Get-Added {
  $here = @(Get-Linux)
  Get-Records | ForEach-Object { $record = $_; $here | Where-Object { $_.Id -eq $record -or $_.Disk -eq $record } }
}

# The one in use: the last, as it took the place of one that no longer started.
# None once that is gone, as the ones before were left for the person to keep; a
# folder Windows never made one in is passed over. Its one account is named, as
# its default can be changed.
function Get-Own {
  $added = @(Get-Added)
  $last = Get-Records | Where-Object { $_ -like '{*}' -or $added.Disk -contains $_ } | Select-Object -Last 1
  $added | Where-Object { $_.Id -eq $last -or $_.Disk -eq $last } | ForEach-Object { $_.Login = 'agent'; $_ }
}

# Runs a shell script in one, by the environment: Windows PowerShell cannot
# pass quotes to a program, and the script may hold the code. As its default
# login where none is given.
function Invoke-Linux($name, $login, $script) {
  $env:LANGALPHA_RUN = $script.Replace("`r", '')
  $as = @(if ($login) { '-u', $login })
  & wsl.exe -d $name @as --cd '~' --exec sh -c 'printenv LANGALPHA_RUN >/dev/null || exit 8; printenv LANGALPHA_RUN | sh'
}

# Takes the helper out of one, with its connection. Says whether none is left.
function Remove-Helper($name, $login) {
  Invoke-Linux $name $login @"
cd "`$HOME/.langalpha/helpers/$deployment" 2>/dev/null || exit 0
if [ -e package-id ]; then /usr/bin/langalpha-helper disconnect $deployment
elif [ -e uninstall.sh ]; then sh uninstall.sh; fi
"@ | Out-Host
  $LASTEXITCODE -eq 0
}

# Whether a wsl.exe command succeeds in time: a WSL that is stuck waits without end.
function Test-Wsl($arguments, $seconds) {
  $run = Start-Process wsl.exe $arguments -WindowStyle Hidden -PassThru
  $null = $run.Handle  # Without which its exit code is lost.
  if (-not $run.WaitForExit($seconds * 1000)) { $null = & taskkill.exe /f /t /pid $run.Id; return $false }
  $run.ExitCode -eq 0
}

function Test-Starts($linux) {
  Test-Wsl "-d $($linux.Name) $(if ($linux.Login) { "-u $($linux.Login) " })--exec true" 60
}

# After a stop, for one that is stuck.
function Test-Restarts($linux) {
  $null = Test-Wsl "--terminate $($linux.Name)" 30
  Test-Starts $linux
}

# What the task runs to hold one open. LANGALPHA_KEEPS names this server, so that
# removing its task ends no other's.
function Get-Hold($linux) {
  $keeps = "--exec env LANGALPHA_KEEPS=$deployment"
  $own = Get-Own
  if (-not $own -or $linux.Id -ne $own.Id) { return "--headless wsl.exe -d $($linux.Name) $keeps sleep infinity" }
  $in = "wsl.exe -d $($own.Name) -u $($own.Login)"
  # ping waits a second less than it counts; `timeout` needs a keyboard. Only
  # fix.ps1's own 3, that it did not start, passes this try by: on a PC that lets
  # no script file run, it is held open all the same. Without a quote in it, as
  # conhost loses those, and the folder can have a space.
  "--headless cmd.exe /d /c ""for %n in (1 6 11 21) do @(ping.exe -n %n 127.0.0.1 >nul" +
    " & powershell.exe -NoProfile -ExecutionPolicy Bypass -Command . `$env:LOCALAPPDATA\langalpha-computers\$deployment\fix.ps1 -Quiet; exit `$LASTEXITCODE" +
    " & if not errorlevel 3 $in $keeps stay-open)"""
}

function Get-Keeper($id) { Get-ScheduledTask "$key-$id" -ErrorAction SilentlyContinue }

# What holds one open now, known by its name and our mark, as conhost may not pass
# a command on to the letter. This account's alone: an administrator is shown
# other people's too. One that ends meanwhile is not listed.
function Get-Holding($name) {
  $me = [Security.Principal.WindowsIdentity]::GetCurrent().User.Value
  Get-CimInstance Win32_Process -Filter "Name = 'wsl.exe' OR Name = 'cmd.exe'" |
    Where-Object { "$($_.CommandLine)".Contains("-d $name ") -and $_.CommandLine.Contains("LANGALPHA_KEEPS=$deployment ") } |
    Where-Object { ($_ | Invoke-CimMethod -MethodName GetOwnerSid -ErrorAction SilentlyContinue).Sid -eq $me }
}

# Stopping a task ends conhost, not what it holds the environment open with.
function Stop-Keeper($task) {
  $null = $task | Disable-ScheduledTask -ErrorAction Stop
  $task | Stop-ScheduledTask -ErrorAction Stop
  # By the name in it, which can be an old one. With all it started, or what
  # starts it again would.
  Get-Holding ($task.Actions[0].Arguments -replace '^.*? -d (\S+) .*$', '$1') |
    ForEach-Object { & cmd.exe /d /c "taskkill.exe /f /t /pid $($_.ProcessId) >nul 2>nul" }
}

# Windows stops an environment nothing runs in, so a task holds it open. Its
# repeat brings it back within a minute; while it runs, a repeat does nothing.
# Ours comes back sooner: its task starts it again itself after 5, 10 and 20
# seconds, then leaves the next start to the repeat. Each try has fix.ps1 look
# first, which says so where it stays down. A distribution of the person's
# own is theirs to stop for a while, to move it or back it up. Says whether it holds.
function Register-Keeper($linux) {
  # One deleted by hand leaves its task, which would hold a later one of its name,
  # and so does one of ours that a new one took the place of.
  # By our own record: an administrator is shown other people's tasks too.
  $kept = @(Get-Content -LiteralPath "$folder\tasks" -ErrorAction SilentlyContinue)
  $used = @((Get-Own).Id; $linux.Id; Get-Content -LiteralPath "$folder\connected" -ErrorAction SilentlyContinue | ForEach-Object { ($_ -split ' ')[0] })
  $gone = @($kept | Where-Object { @((Get-Linux).Id) -notcontains $_ -or $used -notcontains $_ })
  $gone | ForEach-Object { Get-Keeper $_ } | ForEach-Object { Stop-Keeper $_; $_ | Unregister-ScheduledTask -Confirm:$false }
  Set-Content -LiteralPath "$folder\tasks" (@($kept | Where-Object { $gone -notcontains $_ }) + $linux.Id | Select-Object -Unique)
  # One for a name it no longer has tries that one on, and keeps this from starting.
  Get-Keeper $linux.Id | Where-Object { $_.Actions[0].Arguments -ne (Get-Hold $linux) } | ForEach-Object { Stop-Keeper $_ }
  $me = [Security.Principal.WindowsIdentity]::GetCurrent().Name
  $task = @{
    TaskName = "$key-$($linux.Id)"
    Description = "Keeps $($linux.Name) running so $product can reach this PC."
    Action = New-ScheduledTaskAction -Execute "$env:SystemRoot\System32\conhost.exe" -Argument (Get-Hold $linux)
    Trigger = @(
      New-ScheduledTaskTrigger -AtLogOn -User $me
      New-ScheduledTaskTrigger -Once -At (Get-Date) -RepetitionInterval (New-TimeSpan -Minutes 1)
    )
    Principal = New-ScheduledTaskPrincipal -UserId $me -LogonType Interactive -RunLevel Limited
    Settings = New-ScheduledTaskSettingsSet -ExecutionTimeLimit 0 -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -MultipleInstances IgnoreNew -StartWhenAvailable
  }
  # Said at each call: these come from a module, which ours does not reach.
  $null = Register-ScheduledTask @task -Force -ErrorAction Stop
  # From a PowerShell opened as administrator, the person could read it only,
  # and not remove it later.
  $service = New-Object -ComObject Schedule.Service
  $null = $service.Connect()
  $sid = [Security.Principal.WindowsIdentity]::GetCurrent().User.Value
  $null = $service.GetFolder('\').GetTask($task.TaskName).SetSecurityDescriptor("D:(A;;FA;;;$sid)(A;;FA;;;BA)(A;;FA;;;SY)", 0)
  Remove-Item -LiteralPath "$folder\paused" -ErrorAction SilentlyContinue
  Start-Keeper $linux
}

# Has the task hold one open now. A start while it waits for its next try, or
# is on its way out, does nothing, so it is asked again until it holds. Says
# whether it does: without it, one started to look at it stops again soon after.
function Start-Keeper($linux) {
  for ($n = 0; $n -lt 30; $n++) {
    if (Get-Holding $linux.Name | Where-Object { $_.Name -eq 'wsl.exe' }) { return $true }
    Start-ScheduledTask "$key-$($linux.Id)" -ErrorAction Stop
    Start-Sleep 1
  }
  $false
}
