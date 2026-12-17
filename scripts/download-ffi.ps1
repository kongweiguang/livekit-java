#requires -Version 5.1
# @author kongweiguang
<#
.SYNOPSIS
    Downloads, verifies and caches pinned LiveKit FFI native libraries for one or all target platforms.
.DESCRIPTION
    Reads ffi-manifest.properties, verifies each archive SHA-256 before extraction, and writes
    the native library to .ffi-cache/<ffi-version>/<platform>/. Existing cached archives are
    reused only when their SHA-256 still matches the manifest. Use -All to process every
    platform listed in the manifest's targets property.
.PARAMETER Platform
    Target key from ffi-manifest.properties. Defaults to the detected host platform when -All is not set.
.PARAMETER All
    Download, verify and cache every target listed in the manifest. Cannot be combined with -Platform.
.PARAMETER Stage
    Copy each verified native library into livekit-rtc-natives/staging/<platform>/.
.PARAMETER ManifestPath
    Override the manifest path (default: <repo>/ffi-manifest.properties).
#>
[CmdletBinding()]
param(
    [string]$Platform = '',
    [switch]$All,
    [switch]$Stage,
    [string]$ManifestPath = ''
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
Add-Type -AssemblyName System.IO.Compression.FileSystem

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

function Get-DefaultPlatform {
    # Match the runtime host so invoking the script without -Platform on Linux or
    # macOS never silently downloads the Windows archive.
    if ($env:OS -eq 'Windows_NT') {
        return 'windows-x86_64'
    }
    $arch = [System.Runtime.InteropServices.RuntimeInformation]::OSArchitecture.ToString().ToLowerInvariant()
    $isMac = [System.Runtime.InteropServices.RuntimeInformation]::IsOSPlatform(
        [System.Runtime.InteropServices.OSPlatform]::OSX)
    if ($isMac) {
        if ($arch -eq 'arm64') { return 'macos-arm64' }
        return 'macos-x86_64'
    }
    if ($arch -eq 'arm64') { return 'linux-aarch64' }
    return 'linux-x86_64'
}

function Expand-ArchiveLibrary {
    param(
        [string]$ArchivePath,
        [string]$LibraryName,
        [string]$DestinationPath
    )
    $zip = [System.IO.Compression.ZipFile]::OpenRead($ArchivePath)
    try {
        $foundEntries = @($zip.Entries | Where-Object { $_.Name -eq $LibraryName })
        if ($foundEntries.Count -eq 0) {
            $names = ($zip.Entries | ForEach-Object { $_.FullName }) -join ', '
            throw "Native library '$LibraryName' not found in archive $([System.IO.Path]::GetFileName($ArchivePath)). Archive files: $names"
        }
        $entry = $foundEntries[0]
        $inputStream = $entry.Open()
        try {
            $outputStream = [System.IO.File]::Open(
                $DestinationPath,
                [System.IO.FileMode]::Create,
                [System.IO.FileAccess]::Write,
                [System.IO.FileShare]::None)
            try {
                $inputStream.CopyTo($outputStream)
            } finally {
                $outputStream.Dispose()
            }
        } finally {
            $inputStream.Dispose()
        }
        return $entry.Length
    } finally {
        $zip.Dispose()
    }
}

function Invoke-PlatformDownload {
    param(
        [string]$Platform,
        [switch]$Stage
    )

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

    # Always derive the trusted library bytes from the SHA-256-verified cached
    # archive. An existing extracted file is never trusted solely by its presence:
    # it must match the archive entry length and SHA-256, otherwise it is repaired.
    $tempLibrary = Join-Path $cacheDir ("." + $libraryName + ".verify." + [Guid]::NewGuid().ToString('N'))
    try {
        $expectedLength = Expand-ArchiveLibrary `
            -ArchivePath $archivePath `
            -LibraryName $libraryName `
            -DestinationPath $tempLibrary
        $needsReplace = $true
        if (Test-Path -LiteralPath $libraryPath -PathType Leaf) {
            $existingLength = (Get-Item -LiteralPath $libraryPath).Length
            if ($existingLength -eq $expectedLength) {
                $existingHash = Get-Sha256Lower -Path $libraryPath
                $extractedHash = Get-Sha256Lower -Path $tempLibrary
                if ($existingHash -eq $extractedHash) {
                    $needsReplace = $false
                    Write-Host "Verified cached native library against archive: $libraryPath"
                } else {
                    Write-Warning "Cached native library checksum mismatch, repairing: $libraryPath"
                }
            } else {
                Write-Warning "Cached native library size mismatch, repairing: $libraryPath"
            }
        }
        if ($needsReplace) {
            if (Test-Path -LiteralPath $libraryPath) {
                Remove-Item -LiteralPath $libraryPath -Force
            }
            Move-Item -LiteralPath $tempLibrary -Destination $libraryPath -Force
            Write-Host "Extracted verified native library: $libraryPath"
        }
    } finally {
        if (Test-Path -LiteralPath $tempLibrary) {
            Remove-Item -LiteralPath $tempLibrary -Force -ErrorAction SilentlyContinue
        }
    }

    if ($Stage) {
        $stageDir = Join-Path $root "livekit-rtc-natives/staging/$Platform"
        New-Item -ItemType Directory -Force -Path $stageDir | Out-Null
        $stagedPath = Join-Path $stageDir $libraryName
        Copy-Item -LiteralPath $libraryPath -Destination $stagedPath -Force
        Write-Host "Staged native library: $stagedPath"
    }

    Write-Host "Platform: $Platform"
    Write-Host "Library:  $libraryPath"
    Write-Host "SHA-256:  $expectedSha256"
}

if ($All) {
    if ($PSBoundParameters.ContainsKey('Platform')) {
        throw '-All cannot be combined with -Platform.'
    }
    $manifest = Read-Manifest -Path $ManifestPath
    $targetsCsv = Get-ManifestValue -Manifest $manifest -Key 'targets'
    $targets = @($targetsCsv -split ',' |
        ForEach-Object { $_.Trim() } |
        Where-Object { -not [string]::IsNullOrWhiteSpace($_) })
    if ($targets.Count -eq 0) {
        throw 'Manifest property targets is empty.'
    }
} else {
    if ([string]::IsNullOrWhiteSpace($Platform)) {
        $Platform = Get-DefaultPlatform
    }
    $targets = @($Platform)
}

foreach ($target in $targets) {
    if ($Stage) {
        Invoke-PlatformDownload -Platform $target -Stage
    } else {
        Invoke-PlatformDownload -Platform $target
    }
}
