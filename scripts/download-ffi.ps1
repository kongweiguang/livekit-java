#requires -Version 5.1
# @author kongweiguang
<#
.SYNOPSIS
    Downloads, verifies and caches the pinned LiveKit FFI native library for a target platform.
.DESCRIPTION
    Reads ffi-manifest.properties, verifies the archive SHA-256 before extraction, and writes
    the native library to .ffi-cache/<ffi-version>/<platform>/. Existing cached archives are
    reused only when their SHA-256 still matches the manifest.
#>
[CmdletBinding()]
param(
    [string]$Platform = 'windows-x86_64',
    [switch]$Stage,
    [string]$ManifestPath = ''
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

$root = Split-Path -Parent $PSScriptRoot
if ([string]::IsNullOrWhiteSpace($ManifestPath)) {
    $ManifestPath = Join-Path $root 'ffi-manifest.properties'
}

function Read-Manifest {
    param([string]$Path)
    if (-not (Test-Path -LiteralPath $Path -PathType Leaf)) {
        throw "Manifest not found: $Path"
    }
    $map = @{}
    foreach ($line in Get-Content -LiteralPath $Path) {
        $trimmed = $line.Trim()
        if ($trimmed.Length -eq 0 -or $trimmed.StartsWith('#') -or $trimmed.StartsWith(';')) {
            continue
        }
        $separator = $trimmed.IndexOf('=')
        if ($separator -gt 0) {
            $key = $trimmed.Substring(0, $separator).Trim()
            $value = $trimmed.Substring($separator + 1).Trim()
            $map[$key] = $value
        }
    }
    return $map
}

function Get-ManifestValue {
    param(
        [hashtable]$Manifest,
        [string]$Key
    )
    if (-not $Manifest.ContainsKey($Key) -or [string]::IsNullOrWhiteSpace($Manifest[$Key])) {
        throw "Missing manifest property: $Key"
    }
    return $Manifest[$Key]
}

function Get-Sha256Lower {
    param([string]$Path)
    return (Get-FileHash -LiteralPath $Path -Algorithm SHA256).Hash.ToLowerInvariant()
}

$manifest = Read-Manifest -Path $ManifestPath
$version = Get-ManifestValue -Manifest $manifest -Key 'livekit.ffi.version'
$assetName = Get-ManifestValue -Manifest $manifest -Key "target.$Platform.asset"
$libraryName = Get-ManifestValue -Manifest $manifest -Key "target.$Platform.library"
$assetUrl = Get-ManifestValue -Manifest $manifest -Key "target.$Platform.url"
$expectedSha256 = (Get-ManifestValue -Manifest $manifest -Key "target.$Platform.sha256").ToLowerInvariant()

$cacheDir = Join-Path (Join-Path (Join-Path $root '.ffi-cache') $version) $Platform
$archivePath = Join-Path $cacheDir $assetName
$libraryPath = Join-Path $cacheDir $libraryName
New-Item -ItemType Directory -Force -Path $cacheDir | Out-Null

$archiveVerified = $false
if (Test-Path -LiteralPath $archivePath -PathType Leaf) {
    $cachedHash = Get-Sha256Lower -Path $archivePath
    if ($cachedHash -eq $expectedSha256) {
        $archiveVerified = $true
        Write-Host "Using verified cached archive: $archivePath"
    } else {
        Write-Warning "Cached archive checksum mismatch, removing: $archivePath"
        Remove-Item -LiteralPath $archivePath -Force
    }
}

if (-not $archiveVerified) {
    $downloadPath = "$archivePath.download"
    if (Test-Path -LiteralPath $downloadPath) {
        Remove-Item -LiteralPath $downloadPath -Force
    }

    $downloaded = $false
    $gh = Get-Command gh -ErrorAction SilentlyContinue
    if ($null -ne $gh) {
        $releaseTag = Get-ManifestValue -Manifest $manifest -Key 'livekit.ffi.release.tag'
        $ghTempDir = Join-Path $cacheDir '.gh-download'
        if (Test-Path -LiteralPath $ghTempDir) {
            Remove-Item -LiteralPath $ghTempDir -Recurse -Force
        }
        New-Item -ItemType Directory -Force -Path $ghTempDir | Out-Null
        try {
            $previousErrorAction = $ErrorActionPreference
            $ErrorActionPreference = 'Continue'
            try {
                & $gh.Source release download $releaseTag --repo livekit/rust-sdks --pattern $assetName --dir $ghTempDir --clobber | Out-Host
                $ghExitCode = $LASTEXITCODE
            } finally {
                $ErrorActionPreference = $previousErrorAction
            }
            $candidate = Join-Path $ghTempDir $assetName
            if ($ghExitCode -eq 0 -and (Test-Path -LiteralPath $candidate -PathType Leaf)) {
                Move-Item -LiteralPath $candidate -Destination $downloadPath -Force
                $downloaded = $true
            }
        } catch {
            Write-Warning "gh release download failed, falling back to HTTP: $($_.Exception.Message)"
        } finally {
            if (Test-Path -LiteralPath $ghTempDir) {
                Remove-Item -LiteralPath $ghTempDir -Recurse -Force -ErrorAction SilentlyContinue
            }
        }
    }

    if (-not $downloaded) {
        Write-Host "Downloading $assetUrl"
        Invoke-WebRequest -Uri $assetUrl -OutFile $downloadPath -UseBasicParsing
    }

    $actualSha256 = Get-Sha256Lower -Path $downloadPath
    if ($actualSha256 -ne $expectedSha256) {
        Remove-Item -LiteralPath $downloadPath -Force -ErrorAction SilentlyContinue
        throw "SHA-256 verification failed for $assetName. Expected $expectedSha256 but got $actualSha256."
    }
    Move-Item -LiteralPath $downloadPath -Destination $archivePath -Force
    Write-Host "Verified SHA-256: $expectedSha256"
}

if (-not (Test-Path -LiteralPath $libraryPath -PathType Leaf)) {
    $extractDir = Join-Path $cacheDir '.extract'
    if (Test-Path -LiteralPath $extractDir) {
        Remove-Item -LiteralPath $extractDir -Recurse -Force
    }
    New-Item -ItemType Directory -Force -Path $extractDir | Out-Null
    try {
        Expand-Archive -LiteralPath $archivePath -DestinationPath $extractDir -Force
        $found = Get-ChildItem -LiteralPath $extractDir -Recurse -File -Filter $libraryName | Select-Object -First 1
        if ($null -eq $found) {
            $contents = (Get-ChildItem -LiteralPath $extractDir -Recurse -File | ForEach-Object { $_.FullName }) -join ', '
            throw "Native library '$libraryName' not found in archive $assetName. Archive files: $contents"
        }
        Copy-Item -LiteralPath $found.FullName -Destination $libraryPath -Force
    } finally {
        if (Test-Path -LiteralPath $extractDir) {
            Remove-Item -LiteralPath $extractDir -Recurse -Force -ErrorAction SilentlyContinue
        }
    }
    Write-Host "Extracted native library: $libraryPath"
} else {
    Write-Host "Using cached native library: $libraryPath"
}

if ($Stage) {
    $stageDir = Join-Path $root "livekit-rtc-natives/src/main/resources/META-INF/livekit-ffi/$Platform"
    New-Item -ItemType Directory -Force -Path $stageDir | Out-Null
    $stagedPath = Join-Path $stageDir $libraryName
    Copy-Item -LiteralPath $libraryPath -Destination $stagedPath -Force
    Write-Host "Staged native library: $stagedPath"
}

Write-Host "Platform: $Platform"
Write-Host "Library:  $libraryPath"
Write-Host "SHA-256:  $expectedSha256"
