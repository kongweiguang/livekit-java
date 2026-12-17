#requires -Version 5.1
# @author kongweiguang
<#
.SYNOPSIS
    Re-syncs the 14 pinned LiveKit FFI .proto files from rust.sdks.commit and applies the
    deterministic Java package localization used by livekit-rtc.
.DESCRIPTION
    Keeps vendored protos reproducible: downloads the exact upstream files, verifies the
    expected file count, and inserts option java_package / option java_multiple_files after
    the upstream "package livekit.proto;" line without touching the protobuf wire package.
#>
[CmdletBinding()]
param(
    [string]$ManifestPath = ''
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

$root = Split-Path -Parent $PSScriptRoot
if ([string]::IsNullOrWhiteSpace($ManifestPath)) {
    $ManifestPath = Join-Path $root 'ffi-manifest.properties'
}
$protoDir = Join-Path $root 'livekit-rtc/src/main/proto'

function Read-Manifest {
    param([string]$Path)
    $map = @{}
    foreach ($line in Get-Content -LiteralPath $Path) {
        $trimmed = $line.Trim()
        if ($trimmed.Length -eq 0 -or $trimmed.StartsWith('#') -or $trimmed.StartsWith(';')) {
            continue
        }
        $separator = $trimmed.IndexOf('=')
        if ($separator -gt 0) {
            $map[$trimmed.Substring(0, $separator).Trim()] = $trimmed.Substring($separator + 1).Trim()
        }
    }
    return $map
}

function Get-ManifestValue {
    param([hashtable]$Manifest, [string]$Key)
    if (-not $Manifest.ContainsKey($Key) -or [string]::IsNullOrWhiteSpace($Manifest[$Key])) {
        throw "Missing manifest property: $Key"
    }
    return $Manifest[$Key]
}

$manifest = Read-Manifest -Path $ManifestPath
$commit = Get-ManifestValue -Manifest $manifest -Key 'rust.sdks.commit'
$javaPackage = Get-ManifestValue -Manifest $manifest -Key 'proto.java.package'
$javaMultipleFiles = (Get-ManifestValue -Manifest $manifest -Key 'proto.java.multiple.files') -eq 'true'
$protoFiles = (Get-ManifestValue -Manifest $manifest -Key 'proto.files').Split(',') | ForEach-Object { $_.Trim() } | Where-Object { $_ }

if (@($protoFiles).Count -ne 14) {
    throw "Expected 14 proto files in manifest, got $(@($protoFiles).Count)."
}
New-Item -ItemType Directory -Force -Path $protoDir | Out-Null

$gh = Get-Command gh -ErrorAction SilentlyContinue
foreach ($protoName in $protoFiles) {
    $rawContent = $null
    if ($null -ne $gh) {
        $apiPath = "repos/livekit/rust-sdks/contents/livekit-ffi/protocol/${protoName}?ref=${commit}"
        $base64 = & $gh.Source api $apiPath --jq '.content'
        if ($LASTEXITCODE -eq 0 -and -not [string]::IsNullOrWhiteSpace($base64)) {
            $rawContent = [Text.Encoding]::UTF8.GetString([Convert]::FromBase64String(($base64 -replace '\s', '')))
        }
    }
    if ($null -eq $rawContent) {
        $url = "https://raw.githubusercontent.com/livekit/rust-sdks/$commit/livekit-ffi/protocol/$protoName"
        $rawContent = (Invoke-WebRequest -Uri $url -UseBasicParsing).Content
    }

    if ($rawContent -notmatch 'package livekit\.proto;') {
        throw "Upstream $protoName does not declare package livekit.proto;"
    }
    if ($rawContent -match 'option\s+java_package') {
        throw "Upstream $protoName unexpectedly declares java_package; update localization logic."
    }

    $newline = if ($rawContent.Contains("`r`n")) { "`r`n" } else { "`n" }
    $needle = 'package livekit.proto;'
    $index = $rawContent.IndexOf($needle, [StringComparison]::Ordinal)
    $insertAt = $index + $needle.Length
    $baseName = [IO.Path]::GetFileNameWithoutExtension($protoName)
    $outerClassName = ((($baseName -split '_') | ForEach-Object {
        if ($_.Length -gt 0) { $_.Substring(0, 1).ToUpperInvariant() + $_.Substring(1) }
    }) -join '') + (Get-ManifestValue -Manifest $manifest -Key 'proto.java.outer.class.suffix')
    $blockLines = @(
        '// livekit-java localization: keep generated Java classes inside the SDK; the protobuf wire format is unchanged.',
        "option java_package = `"$javaPackage`";"
    )
    if ($javaMultipleFiles) {
        $blockLines += 'option java_multiple_files = true;'
    }
    $blockLines += "option java_outer_classname = `"$outerClassName`";"
    $block = $newline + $newline + ($blockLines -join $newline)
    $patched = $rawContent.Insert($insertAt, $block)
    $target = Join-Path $protoDir $protoName
    [IO.File]::WriteAllText($target, $patched, [Text.UTF8Encoding]::new($false))
    Write-Host "Synced $protoName"
}

Write-Host "Synced $(@($protoFiles).Count) proto files from rust-sdks@$commit into $protoDir"
