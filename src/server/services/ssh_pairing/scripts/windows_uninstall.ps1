# Takes off this PC what connecting it added.
$ErrorActionPreference = 'Stop'
$product = PRODUCT
$deployment = DEPLOYMENT
$folder = $PSScriptRoot
$registry = 'HKCU:\Software\Microsoft\Windows\CurrentVersion'
$env:WSL_UTF8 = '1'
$env:WSLENV = 'LANGALPHA_RUN/u:LANGALPHA_TO/up'
[Console]::OutputEncoding = [Text.Encoding]::UTF8
$key = "langalpha-$deployment"
$helpers = "`$HOME/.langalpha/helpers/$deployment"

function Get-Name($id) { (Get-ItemProperty "$registry\Lxss\$id" -ErrorAction SilentlyContinue).DistributionName }
function Invoke-Linux($name, $user, $script) {
  $env:LANGALPHA_RUN = $script.Replace("`r", '')
  $as = @(if ($user) { '-u', $user })
  & wsl.exe -d $name @as --exec sh -c 'printenv LANGALPHA_RUN >/dev/null || exit 8; printenv LANGALPHA_RUN | sh'
}

function Get-Keeper($id) { Get-ScheduledTask "$key-$id" -ErrorAction SilentlyContinue }

# Stopping a task ends conhost, not what it holds the environment open with.
function Stop-Keeper($task) {
  $null = $task | Disable-ScheduledTask -ErrorAction Stop
  $task | Stop-ScheduledTask -ErrorAction Stop
  $held = $task.Actions[0].Arguments -replace '^--headless ', ''
  # With all it started, or what starts the environment again would.
  Get-CimInstance Win32_Process -Filter "Name = 'wsl.exe' OR Name = 'cmd.exe'" | Where-Object { $_.CommandLine -eq $held } |
    ForEach-Object { & cmd.exe /d /c "taskkill.exe /f /t /pid $($_.ProcessId) >nul 2>nul" }
}

# Copies the home, and any workspaces in a hidden folder there or outside it.
# Says "copied" only once every path listed here is there and no other, none
# changed since: Windows takes names that differ in case for one.
function Copy-Work($name, $to) {
  $null = New-Item -ItemType Directory $to
  $env:LANGALPHA_TO = $to
  $said = Invoke-Linux $name root @'
set -eu
[ -d "$LANGALPHA_TO" ]
# Nothing of the account's may run and write, the helper first of all. Undone
# by the next start.
user=$(id -u agent)
systemctl mask --runtime --now "user@$user.service" >/dev/null 2>&1
n=0
while pkill -KILL -u agent; do n=$((n + 1)); [ "$n" -lt 20 ]; sleep 0.5; done

export LC_ALL=C
work=$(mktemp -d)
cd "$work"
touch started home outside internal
find / -xdev -name .langalpha-root > roots
# A line that is no whole path is a name with a line break, unreadable here.
if grep -qv '^/.*/\.langalpha-root$' roots; then exit 1; fi

# Lists hold whole paths, each ended by a NUL.
for f in /home/agent/*; do [ ! -e "$f" ] && [ ! -L "$f" ] || printf '%s\0' "$f"; done > home.from
: > outside.from
while IFS= read -r mark; do
  [ -f "$mark" ] || continue
  root=${mark%/*} side=
  case $root in
    /home/agent) [ ! -e "$root/.agents" ] || printf '%s\0' "$root/.agents" >> home.from ;;
    /home/agent/[!.]*) ;;
    /home/agent/*) side=home top=/home/agent ;;
    *) side=outside top= ;;
  esac
  if [ "$side" ]; then
    printf '%s\0' "$root" >> $side.from
    above=${root%/*}
    while [ "$above" != "$top" ]; do printf '%s\0' "$above" >> $side; above=${above%/*}; done
  fi
  # A computer's keys are never read into a copy. What it set aside for the
  # person is theirs, and so is all beside a mark that is no computer's id.
  owner=$(head -n 1 "$mark")
  if printf '%s\n' "$owner" | grep -qxE '[0-9a-f]{32}' && [ -d "$root/_internal" ]; then
    find "$root/_internal" -mindepth 1 -maxdepth 1 ! -name leftovers -print0 >> internal
  fi
done < roots
: > keys
[ ! -s internal ] || find -files0-from internal -print0 > keys
sort -zu -o keys keys
for side in home outside; do
  [ ! -s $side.from ] || find -files0-from $side.from \( -type f -o -type d -o -type l \) -print0 >> $side
  sort -zu -o $side $side
  comm -z -23 $side keys > $side.list
done

bring() { # side, what its paths lose, to
  [ -s "$1.list" ] || return 0
  { tar -cP --mode=u+w --transform "flags=rSh;s,^$2/,./," --no-recursion --null -T "$1.list" -f - || touch failed; } |
    tar -C "$3" -xP --keep-old-files --no-same-owner --no-same-permissions -f -
  [ ! -e failed ]
}
bring home /home/agent "$LANGALPHA_TO"
sed -z 's,^/home/agent/,,' home.list > expected
if [ -s outside.list ]; then
  apart='outside the home folder'
  while [ -e "$LANGALPHA_TO/$apart" ] || [ -L "$LANGALPHA_TO/$apart" ]; do apart="$apart again"; done
  mkdir "$LANGALPHA_TO/$apart"
  bring outside '' "$LANGALPHA_TO/$apart"
  { printf '%s\0' "$apart"; sed -z "s,^,$apart," outside.list; } >> expected
fi
sort -z -o expected expected
find "$LANGALPHA_TO" -mindepth 1 -printf '%P\0' > there
sort -z -o there there
cmp -s expected there
# Someone may have opened it meanwhile.
if pgrep -u agent >/dev/null; then exit 1; fi
changed=$(find /home/agent -cnewer started)
[ -z "$changed" ]
while IFS= read -r mark; do
  changed=$(find "${mark%/*}" -cnewer started)
  [ -z "$changed" ]
done < roots
echo copied
'@
  $LASTEXITCODE -eq 0 -and $said -eq 'copied'
}

function Stop-Linux($name) {
  $null = & wsl.exe --terminate $name
  if ($LASTEXITCODE) { throw "$name could not be stopped. Try again." }
}

$lock = $null
try {
  try { $lock = [IO.File]::Open("$folder\lock", 'OpenOrCreate', 'ReadWrite', 'None') }
  catch { throw "$product is being set up or removed in another window. Finish there first." }
  $id = Get-Content -LiteralPath "$folder\environment" -ErrorAction SilentlyContinue
  $own = if ($id) { Get-Name $id }
  Write-Host "This disconnects this PC from $product at $(SERVER)."
  $typed = ''
  if ($own) {
    $copy = Join-Path $env:USERPROFILE "$own files $(Get-Date -Format yyyy-MM-dd-HHmmss)"
    Write-Host "It also stops what the agent is doing here and deletes $own, its Linux environment, with the workspaces and everything else in it."
    Write-Host "  1  First copy the workspaces to $copy (recommended)"
    Write-Host '  2  Delete them'
    do { $typed = (Read-Host 'Type a number, press Enter for 1, or Ctrl+C to stop').Trim() } until ($typed -in '', '1', '2')
  } else {
    $null = Read-Host 'Press Enter to continue, or Ctrl+C to stop'
  }

  if ($own) {
    # The name may have passed to another while this waited.
    $same = { if ((Get-Name $id) -ne $own) { throw "$own changed while this ran. Try again." } }
    & $same
    $disk = (Get-ItemProperty "$registry\Lxss\$id").BasePath -replace '^\\\\\?\\'
    $keeper = @(Get-Keeper $id)
    # Not a catch, which Ctrl+C passes by.
    $deleted = $false
    try {
      $keeper | ForEach-Object { Stop-Keeper $_ }
      Stop-Linux $own
      if ($typed -ne '2') {
        Write-Host 'Copying...'
        if (-not (Copy-Work $own $copy)) { throw "Not every file could be copied, so $own was kept. What was copied is in $copy." }
      }
      & $same
      & wsl.exe --unregister $own | Out-Host
      if ($LASTEXITCODE) { throw "$own could not be deleted. Try again." }
      $deleted = $true
    } finally {
      if (-not $deleted) {
        # A new start, as the copy left its account's services off.
        if ((Get-Name $id) -eq $own) { $null = & wsl.exe --terminate $own }
        $keeper | Enable-ScheduledTask -ErrorAction Stop | Start-ScheduledTask -ErrorAction Stop
        Write-Host $(if ($keeper) { "$own connects again by itself." } else { "$own is disconnected. Use Reconnect in $product to connect it." })
      }
    }
    foreach ($left in $disk, (Split-Path $disk)) {
      if ($left -ne $folder -and (Test-Path -LiteralPath $left) -and -not (Get-ChildItem -LiteralPath $left -Force)) { Remove-Item -LiteralPath $left }
    }
  }
  foreach ($line in @(Get-Content -LiteralPath "$folder\connected" -ErrorAction SilentlyContinue)) {
    $linux, $login = $line -split ' ', 2
    $name = Get-Name $linux
    if ($name) {
      # 1 is no such login, which left nothing connected.
      Invoke-Linux $name root "id -- '$login'" | Out-Null
      if ($LASTEXITCODE -eq 1) { continue }
      Invoke-Linux $name $login @"
cd "$helpers" 2>/dev/null || exit 0
if [ -e package-id ]; then /usr/bin/langalpha-helper disconnect $deployment
elif [ -e uninstall.sh ]; then sh uninstall.sh; fi
"@ | Out-Host
      if ($LASTEXITCODE) { throw "The helper in $name could not be removed. Start $name and try again." }
    }
  }
  # Every one made here, as a distribution deleted by hand leaves its own.
  Get-Content -LiteralPath "$folder\tasks" -ErrorAction SilentlyContinue | ForEach-Object { Get-Keeper $_ } | ForEach-Object { Stop-Keeper $_; $_ | Unregister-ScheduledTask -Confirm:$false -ErrorAction Stop }
  $link = Get-Content -LiteralPath "$folder\shortcut" -Encoding UTF8 -ErrorAction SilentlyContinue
  if ($link) { Remove-Item -LiteralPath $link -ErrorAction SilentlyContinue }
  $lock.Dispose()
  Remove-Item "$registry\Uninstall\$key" -ErrorAction SilentlyContinue
  # A disk nothing here accounts for is not this script's to delete.
  $disks = @(Get-ChildItem -LiteralPath $folder -Recurse -Filter *.vhdx)
  if ($disks) { Write-Host "Left in place, as Windows does not list what it belongs to: $($disks.FullName -join ', ')" }
  else {
    Remove-Item -LiteralPath $folder -Recurse -Force
    $shared = Split-Path $folder
    if (-not (Get-ChildItem -LiteralPath $shared)) { Remove-Item -LiteralPath $shared }
  }
  if ($own -and $typed -ne '2') { Invoke-Item -LiteralPath $copy }
  Write-Host "Done. The computer stays listed in $product, offline, until you remove it there."
} catch {
  Write-Host $_.Exception.Message -ForegroundColor Red
} finally {
  if ($lock) { $lock.Dispose() }
}
$null = Read-Host 'Press Enter to close'
