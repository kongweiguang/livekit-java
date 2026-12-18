#requires -Version 5.1
# @author kongweiguang
<#
.SYNOPSIS
    Manages a local development livekit-server inside WSL Ubuntu-22.04.
.DESCRIPTION
    -Action start  installs livekit-server (official installer) when missing, starts it in dev mode
                   bound to 0.0.0.0, and waits for the HTTP health check on port 7880.
    -Action stop   stops the dev server started by this script.
    -Action status reports health and prints the local development URL and dev credentials.
#>
[CmdletBinding()]
param(
    [ValidateSet('start', 'stop', 'status')]
    [string]$Action = 'status',
    [string]$Distro = 'Ubuntu-22.04'
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

# Windows clients use localhost because WSL2's relay may bind ::1/localhost while refusing IPv4 127.0.0.1.
$LiveKitUrl = 'ws://localhost:7880'
$HealthUrl = 'http://127.0.0.1:7880'
$DevApiKey = 'devkey'
$DevApiSecret = 'secret'

function Invoke-WslBash {
    param(
        [string]$Script,
        [switch]$AllowFailure
    )
    # Pass the bash script as base64 so Windows/PowerShell/wsl argument quoting cannot
    # mangle shell variables such as $!, quotes, or multi-line here-strings.
    $encoded = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes($Script))
    $previous = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try {
        $output = & wsl.exe -d $Distro -- bash -lc "echo $encoded | base64 -d | bash" 2>&1
        $exitCode = $LASTEXITCODE
    } finally {
        $ErrorActionPreference = $previous
    }
    $text = ($output | Out-String).Trim()
    if (-not $AllowFailure -and $exitCode -ne 0) {
        throw "WSL script failed with exit code ${exitCode}:`n${text}"
    }
    return [pscustomobject]@{
        ExitCode = $exitCode
        Output = $text
    }
}

function Assert-WslDistro {
    $result = Invoke-WslBash -Script 'true' -AllowFailure
    if ($result.ExitCode -ne 0) {
        throw "WSL distro '$Distro' is not available. Install and start it first, e.g. 'wsl --install -d $Distro'."
    }
}

function Test-LiveKitHealth {
    # Check http://127.0.0.1:7880 inside the distro: WSL2's Windows localhost relay can bind
    # only ::1, while the server itself listens on 127.0.0.1 inside WSL on port 7880.
    $probe = Invoke-WslBash -Script "if command -v curl >/dev/null 2>&1; then curl -fsS --max-time 2 $HealthUrl >/dev/null 2>&1; else wget -q -T 2 -O /dev/null $HealthUrl; fi" -AllowFailure
    return ($probe.ExitCode -eq 0)
}

function Write-ConnectionInfo {
    Write-Host "URL:        $LiveKitUrl"
    Write-Host "API key:    $DevApiKey"
    Write-Host "API secret: $DevApiSecret"
}

function Ensure-LiveKitServer {
    $probe = Invoke-WslBash -Script 'command -v livekit-server || true' -AllowFailure
    if (-not [string]::IsNullOrWhiteSpace($probe.Output)) {
        return
    }
    Write-Host "livekit-server is not installed in WSL $Distro; installing via https://get.livekit.io ..."
    $install = Invoke-WslBash -Script 'curl -fsSL https://get.livekit.io | bash' -AllowFailure
    if ($install.ExitCode -ne 0) {
        throw "Failed to install livekit-server:`n$($install.Output)"
    }
    $verify = Invoke-WslBash -Script 'command -v livekit-server || true' -AllowFailure
    if ([string]::IsNullOrWhiteSpace($verify.Output)) {
        throw 'livekit-server install finished but the binary was not found on PATH in WSL.'
    }
    Write-Host "Installed livekit-server at $($verify.Output)"
}

function Start-LiveKit {
    Assert-WslDistro
    Ensure-LiveKitServer
    if (Test-LiveKitHealth) {
        Write-Host "livekit-server is already running and healthy at $HealthUrl"
        Write-ConnectionInfo
        return
    }

    $startScript = @'
if [ -f /tmp/livekit-server.pid ]; then
  old_pid="$(cat /tmp/livekit-server.pid 2>/dev/null || true)"
  if [ -n "$old_pid" ] && kill -0 "$old_pid" 2>/dev/null; then
    echo already-running
    exit 0
  fi
fi
rm -f /tmp/livekit-server.pid
nohup livekit-server --dev --bind 0.0.0.0 >/tmp/livekit-server.log 2>&1 < /dev/null &
pid=$!
echo "$pid" > /tmp/livekit-server.pid
sleep 1
if kill -0 "$pid" 2>/dev/null; then
  echo "started pid=$pid"
else
  echo "failed-to-start"
  tail -n 40 /tmp/livekit-server.log 2>/dev/null || true
  exit 1
fi
'@
    $start = Invoke-WslBash -Script $startScript
    Write-Host $start.Output

    $deadline = (Get-Date).AddSeconds(20)
    while ((Get-Date) -lt $deadline) {
        if (Test-LiveKitHealth) {
            Write-Host "livekit-server is healthy at $HealthUrl"
            Write-ConnectionInfo
            return
        }
        Start-Sleep -Milliseconds 500
    }

    $log = Invoke-WslBash -Script 'tail -n 40 /tmp/livekit-server.log 2>/dev/null || true' -AllowFailure
    throw "livekit-server did not become healthy at $HealthUrl within 20 seconds.`n$($log.Output)"
}

function Stop-LiveKit {
    Assert-WslDistro
    $stopScript = @'
if [ -f /tmp/livekit-server.pid ]; then
  pid="$(cat /tmp/livekit-server.pid 2>/dev/null || true)"
  if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
    kill "$pid" 2>/dev/null || true
  fi
  rm -f /tmp/livekit-server.pid
fi
pkill -f '[l]ivekit-server --dev' 2>/dev/null || true
exit 0
'@
    $null = Invoke-WslBash -Script $stopScript

    $deadline = (Get-Date).AddSeconds(10)
    while ((Get-Date) -lt $deadline) {
        if (-not (Test-LiveKitHealth)) {
            Write-Host 'livekit-server stopped.'
            return
        }
        Start-Sleep -Milliseconds 300
    }
    Write-Warning "livekit-server may still be shutting down at $HealthUrl"
}

switch ($Action) {
    'start' {
        Start-LiveKit
    }
    'stop' {
        Stop-LiveKit
    }
    'status' {
        Assert-WslDistro
        $binary = Invoke-WslBash -Script 'if command -v livekit-server >/dev/null 2>&1; then command -v livekit-server; else echo missing; fi' -AllowFailure
        $healthy = Test-LiveKitHealth
        Write-Host "WSL distro: $Distro"
        Write-Host "Server bin: $($binary.Output)"
        if ($healthy) {
            Write-Host "Status:     running (healthy at $HealthUrl)"
        } else {
            Write-Host "Status:     stopped"
        }
        Write-ConnectionInfo
    }
}
