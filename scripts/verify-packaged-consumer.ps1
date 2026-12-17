#requires -Version 5.1
# @author kongweiguang
<#
.SYNOPSIS
    Verifies packaged Maven artifacts with a stock JDK 21 consumer process.
.DESCRIPTION
    Stages the verified cached native library into livekit-rtc-natives, packages the full
    reactor with the matching natives profile, then compiles and launches a minimal smoke
    consumer using ONLY the packaged livekit-rtc JAR, the classified natives JAR and the
    declared runtime dependencies (jna, protobuf-java, slf4j-api). No --enable-preview flag,
    no -Dlivekit.ffi.path system property and no LIVEKIT_LIB_PATH environment variable are
    used; the child process must extract the native library from the classified JAR.
    The staged livekit-rtc-natives/staging directory is always removed afterwards.
#>
[CmdletBinding()]
param(
    [string]$Platform = ''
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

$root = Split-Path -Parent $PSScriptRoot
$stagingDir = Join-Path $root 'livekit-rtc-natives/staging'
$tempRoot = Join-Path ([System.IO.Path]::GetTempPath()) ('livekit-packaged-consumer-' + [Guid]::NewGuid().ToString('N'))
# Single authoritative classifier list shared by cleanup, packaging and verification.
$AllClassifiers = @('windows-x86_64', 'linux-x86_64', 'linux-aarch64', 'macos-arm64', 'macos-x86_64')

function Get-PomProperty {
    param(
        [string]$PomText,
        [string]$Name
    )
    $pattern = '<' + [Regex]::Escape($Name) + '>([^<]+)</' + [Regex]::Escape($Name) + '>'
    if ($PomText -match $pattern) {
        return $Matches[1].Trim()
    }
    throw "Property '$Name' not found in root pom.xml"
}

function Get-RootProjectVersion {
    param([string]$PomText)
    # Anchor on the reactor root artifactId so future parent/plugin metadata cannot shadow it.
    if ($PomText -match '<artifactId>\s*livekit-java-parent\s*</artifactId>\s*<version>\s*([^<\s]+)\s*</version>') {
        return $Matches[1]
    }
    return Get-PomProperty -PomText $PomText -Name 'version'
}

function Get-DefaultPlatform {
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

function Get-Sha256Lower {
    param([string]$Path)
    return (Get-FileHash -LiteralPath $Path -Algorithm SHA256).Hash.ToLowerInvariant()
}

function Get-ZipEntrySha256 {
    param(
        [string]$ZipPath,
        [string]$EntryName
    )
    Add-Type -AssemblyName System.IO.Compression.FileSystem
    $zip = [System.IO.Compression.ZipFile]::OpenRead($ZipPath)
    try {
        $entry = $zip.Entries | Where-Object { $_.FullName -eq $EntryName } | Select-Object -First 1
        if ($null -eq $entry) {
            throw "ZIP entry '$EntryName' not found in $ZipPath"
        }
        $stream = $entry.Open()
        $sha = [System.Security.Cryptography.SHA256]::Create()
        try {
            $bytes = $sha.ComputeHash($stream)
            return ([System.BitConverter]::ToString($bytes) -replace '-', '').ToLowerInvariant()
        } finally {
            $sha.Dispose()
            $stream.Dispose()
        }
    } finally {
        $zip.Dispose()
    }
}

function Get-ForeignClassifierPattern {
    param([string]$CurrentPlatform)
    $alternatives = @($AllClassifiers |
        Where-Object { $_ -ne $CurrentPlatform } |
        ForEach-Object { [Regex]::Escape($_) })
    if ($alternatives.Count -eq 0) {
        throw "Unknown current platform '$CurrentPlatform'; expected one of: $($AllClassifiers -join ', ')"
    }
    return '-(' + ($alternatives -join '|') + ')\.jar$'
}

function Remove-ForeignClassifierJars {
    param(
        [string]$NativesTarget,
        [string]$CurrentPlatform
    )
    if (-not (Test-Path -LiteralPath $NativesTarget -PathType Container)) {
        return
    }
    $foreignPattern = Get-ForeignClassifierPattern -CurrentPlatform $CurrentPlatform
    $foreign = @(Get-ChildItem -LiteralPath $NativesTarget -Filter 'livekit-rtc-natives-*.jar' -File |
        Where-Object { $_.Name -match $foreignPattern })
    foreach ($jar in $foreign) {
        Remove-Item -LiteralPath $jar.FullName -Force
        Write-Host "Removed foreign classifier JAR from real target: $($jar.Name)"
    }
}

function Get-NativeLibraryName {
    param([string]$TargetPlatform)
    if ($TargetPlatform.StartsWith('windows-')) {
        return 'livekit_ffi.dll'
    }
    if ($TargetPlatform.StartsWith('macos-')) {
        return 'liblivekit_ffi.dylib'
    }
    return 'liblivekit_ffi.so'
}

function Get-ZipEntries {
    param([string]$ZipPath)
    Add-Type -AssemblyName System.IO.Compression.FileSystem
    $zip = [System.IO.Compression.ZipFile]::OpenRead($ZipPath)
    try {
        return @($zip.Entries | ForEach-Object { $_.FullName })
    } finally {
        $zip.Dispose()
    }
}

function Assert-NoNativeBinaries {
    param(
        [string]$JarPath,
        [string]$Description
    )
    if (-not (Test-Path -LiteralPath $JarPath -PathType Leaf)) {
        throw "$Description JAR not found: $JarPath"
    }
    $entries = Get-ZipEntries -ZipPath $JarPath
    $nativeEntries = @($entries | Where-Object { $_ -match '\.(dll|so|dylib)$' })
    if ($nativeEntries.Count -gt 0) {
        throw "$Description JAR $JarPath must not contain native binaries: $($nativeEntries -join ', ')"
    }
}

function Resolve-Tool {
    param(
        [string]$Name,
        [string]$JavaHome
    )
    $fileName = if ($env:OS -eq 'Windows_NT') { $Name + '.exe' } else { $Name }
    if (-not [string]::IsNullOrWhiteSpace($JavaHome)) {
        $candidate = Join-Path (Join-Path $JavaHome 'bin') $fileName
        if (Test-Path -LiteralPath $candidate -PathType Leaf) {
            return $candidate
        }
    }
    $command = Get-Command $Name -ErrorAction SilentlyContinue
    if ($null -eq $command) {
        throw "Required JDK tool '$Name' was not found. Install JDK 21 and set JAVA_HOME or PATH."
    }
    return $command.Source
}

function Invoke-Checked {
    param(
        [string]$FilePath,
        [string[]]$Arguments,
        [string]$WorkingDirectory
    )
    Write-Host "> $FilePath $($Arguments -join ' ')"
    # Do not append 2>&1: Windows PowerShell 5.1 turns redirected native stderr into
    # terminating NativeCommandError records under $ErrorActionPreference = 'Stop'.
    # Streaming output directly keeps stderr on the host and checks exit code explicitly.
    Push-Location $WorkingDirectory
    try {
        & $FilePath @Arguments
        $exitCode = $LASTEXITCODE
    } finally {
        Pop-Location
    }
    if ($exitCode -ne 0) {
        throw "Command failed with exit code ${exitCode}: $FilePath $($Arguments -join ' ')"
    }
}

function Invoke-CapturedProcess {
    param(
        [string]$FilePath,
        [string[]]$Arguments,
        [string]$WorkingDirectory,
        [int]$TimeoutMilliseconds = 60000
    )
    # ProcessStartInfo captures both streams without relying on PowerShell's native
    # redirection semantics, so Windows PowerShell 5.1 never raises NativeCommandError
    # for stderr output (for example `java -version`) on a successful process exit.
    $quotedArguments = @()
    foreach ($argument in $Arguments) {
        if ($argument -match '[\s"]') {
            $quotedArguments += '"' + ($argument -replace '"', '\"') + '"'
        } else {
            $quotedArguments += $argument
        }
    }
    $psi = New-Object System.Diagnostics.ProcessStartInfo
    $psi.FileName = $FilePath
    $psi.Arguments = ($quotedArguments -join ' ')
    $psi.WorkingDirectory = $WorkingDirectory
    $psi.UseShellExecute = $false
    $psi.RedirectStandardOutput = $true
    $psi.RedirectStandardError = $true
    $psi.CreateNoWindow = $true
    $process = New-Object System.Diagnostics.Process
    $process.StartInfo = $psi
    if (-not $process.Start()) {
        throw "Failed to start process: $FilePath"
    }
    $stdoutTask = $process.StandardOutput.ReadToEndAsync()
    $stderrTask = $process.StandardError.ReadToEndAsync()
    if (-not $process.WaitForExit($TimeoutMilliseconds)) {
        try { $process.Kill() } catch { }
        throw "Process timed out after $TimeoutMilliseconds ms: $FilePath"
    }
    $process.WaitForExit()
    return [pscustomobject]@{
        ExitCode = $process.ExitCode
        StdOut = $stdoutTask.Result
        StdErr = $stderrTask.Result
    }
}

$success = $false
try {
    if ([string]::IsNullOrWhiteSpace($Platform)) {
        $Platform = Get-DefaultPlatform
    }
    $pomText = Get-Content -Raw -LiteralPath (Join-Path $root 'pom.xml')
    $mvnVersion = Get-RootProjectVersion -PomText $pomText
    $pathSeparator = [System.IO.Path]::PathSeparator.ToString()
    $jnaVersion = Get-PomProperty -PomText $pomText -Name 'jna.version'
    $protobufVersion = Get-PomProperty -PomText $pomText -Name 'protobuf.version'
    $slf4jVersion = Get-PomProperty -PomText $pomText -Name 'slf4j.version'
    $libraryName = Get-NativeLibraryName -TargetPlatform $Platform

    New-Item -ItemType Directory -Force -Path $tempRoot | Out-Null
    $smokeClasses = Join-Path $tempRoot 'smoke-classes'
    $consumerTmp = Join-Path $tempRoot 'java-tmp'
    New-Item -ItemType Directory -Force -Path $smokeClasses | Out-Null
    New-Item -ItemType Directory -Force -Path $consumerTmp | Out-Null

    $realNativesTarget = Join-Path $root 'livekit-rtc-natives/target'
    Remove-ForeignClassifierJars -NativesTarget $realNativesTarget -CurrentPlatform $Platform

    Write-Host '=== 1. Stage verified native library ==='
    $downloadScript = Join-Path (Join-Path $root 'scripts') 'download-ffi.ps1'
    if (-not (Test-Path -LiteralPath $downloadScript -PathType Leaf)) {
        throw "Missing native download script: $downloadScript"
    }
    & $downloadScript -Platform $Platform -Stage
    $stagedLibrary = Join-Path (Join-Path $stagingDir $Platform) $libraryName
    if (-not (Test-Path -LiteralPath $stagedLibrary -PathType Leaf)) {
        throw "Native staging failed; expected $stagedLibrary"
    }
    $stagedLibrarySha256 = Get-Sha256Lower -Path $stagedLibrary

    Write-Host '=== 2. Package full reactor with natives profile ==='
    $mvnwName = if ($env:OS -eq 'Windows_NT') { 'mvnw.cmd' } else { 'mvnw' }
    $mvnw = Join-Path $root $mvnwName
    if (-not (Test-Path -LiteralPath $mvnw -PathType Leaf)) {
        throw "Missing Maven wrapper: $mvnw"
    }
    $mavenArgs = @(
        'package',
        '-DskipTests',
        "-Pnatives-$Platform"
    )
    Invoke-Checked -FilePath $mvnw -Arguments $mavenArgs -WorkingDirectory $root

    $coreJar = Join-Path $root "livekit-rtc/target/livekit-rtc-$mvnVersion.jar"
    $nativesJar = Join-Path $root "livekit-rtc-natives/target/livekit-rtc-natives-$mvnVersion-$Platform.jar"
    $unclassifiedNativesJar = Join-Path $root "livekit-rtc-natives/target/livekit-rtc-natives-$mvnVersion.jar"
    $sourcesNativesJar = Join-Path $root "livekit-rtc-natives/target/livekit-rtc-natives-$mvnVersion-sources.jar"
    $javadocNativesJar = Join-Path $root "livekit-rtc-natives/target/livekit-rtc-natives-$mvnVersion-javadoc.jar"
    if (-not (Test-Path -LiteralPath $coreJar -PathType Leaf)) {
        throw "Packaged core JAR not found: $coreJar"
    }
    if (-not (Test-Path -LiteralPath $nativesJar -PathType Leaf)) {
        throw "Packaged natives JAR not found: $nativesJar"
    }

    $expectedEntry = "META-INF/livekit-ffi/$Platform/$libraryName"
    $entries = Get-ZipEntries -ZipPath $nativesJar
    if ($entries -notcontains $expectedEntry) {
        throw "Natives JAR $nativesJar does not contain $expectedEntry"
    }
    $packagedDllSha256 = Get-ZipEntrySha256 -ZipPath $nativesJar -EntryName $expectedEntry
    if ($packagedDllSha256 -ne $stagedLibrarySha256) {
        throw "Packaged native library SHA-256 mismatch: staged=$stagedLibrarySha256 packaged=$packagedDllSha256"
    }
    Write-Host "Verified packaged DLL SHA-256 matches verified cached library: $packagedDllSha256"
    Assert-NoNativeBinaries -JarPath $unclassifiedNativesJar -Description 'Unclassified natives'
    Assert-NoNativeBinaries -JarPath $sourcesNativesJar -Description 'Natives sources'
    Assert-NoNativeBinaries -JarPath $javadocNativesJar -Description 'Natives javadoc'
    Write-Host "Verified classified natives JAR contains $expectedEntry"
    Write-Host 'Verified unclassified, sources and javadoc natives JARs contain zero native binaries'

    Write-Host '=== 3. Resolve runtime dependencies ==='
    $m2Home = $env:USERPROFILE
    if ([string]::IsNullOrWhiteSpace($m2Home)) {
        $m2Home = $env:HOME
    }
    if ([string]::IsNullOrWhiteSpace($m2Home)) {
        throw 'Cannot resolve Maven local repository: USERPROFILE/HOME is not set'
    }
    $m2Repo = Join-Path (Join-Path $m2Home '.m2') 'repository'
    $jnaJar = Join-Path $m2Repo "net/java/dev/jna/jna/$jnaVersion/jna-$jnaVersion.jar"
    $protobufJar = Join-Path $m2Repo "com/google/protobuf/protobuf-java/$protobufVersion/protobuf-java-$protobufVersion.jar"
    $slf4jJar = Join-Path $m2Repo "org/slf4j/slf4j-api/$slf4jVersion/slf4j-api-$slf4jVersion.jar"
    foreach ($dependencyJar in @($jnaJar, $protobufJar, $slf4jJar)) {
        if (-not (Test-Path -LiteralPath $dependencyJar -PathType Leaf)) {
            throw "Runtime dependency JAR not found in local repository: $dependencyJar"
        }
    }

    Write-Host '=== 4. Compile smoke consumer against packaged artifacts ==='
    $javaHome = $env:JAVA_HOME
    $javac = Resolve-Tool -Name 'javac' -JavaHome $javaHome
    $java = Resolve-Tool -Name 'java' -JavaHome $javaHome
    $javaVersionResult = Invoke-CapturedProcess -FilePath $java -Arguments @('-version') -WorkingDirectory $root
    $javaVersionText = (($javaVersionResult.StdOut + "`n" + $javaVersionResult.StdErr)).Trim()
    if ($javaVersionResult.ExitCode -ne 0) {
        throw "Failed to query Java version (exit code $($javaVersionResult.ExitCode)):`n$javaVersionText"
    }
    if ($javaVersionText -notmatch 'version "21[\.\"]') {
        throw "Stock JDK 21 is required for packaged consumer verification:`n$javaVersionText"
    }
    $smokeSource = Join-Path $root 'livekit-rtc-examples/src/main/java/io/github/kongweiguang/livekit/rtc/examples/PackagedConsumerSmoke.java'
    if (-not (Test-Path -LiteralPath $smokeSource -PathType Leaf)) {
        throw "Missing packaged consumer smoke source: $smokeSource"
    }
    $dependencyJars = @($jnaJar, $protobufJar, $slf4jJar)
    $compileClasspath = (@($coreJar, $nativesJar) + $dependencyJars) -join $pathSeparator
    Invoke-Checked -FilePath $javac -Arguments @(
        '-encoding', 'UTF-8',
        '-d', $smokeClasses,
        '-cp', $compileClasspath,
        $smokeSource
    ) -WorkingDirectory $root

    Write-Host '=== 5. Launch fresh stock JDK 21 consumer ==='
    $runtimeClasspath = (@($coreJar, $nativesJar) + $dependencyJars + @($smokeClasses)) -join $pathSeparator
    $psi = New-Object System.Diagnostics.ProcessStartInfo
    $psi.FileName = $java
    $psi.Arguments = "-Djava.io.tmpdir=`"$consumerTmp`" -cp `"$runtimeClasspath`" io.github.kongweiguang.livekit.rtc.examples.PackagedConsumerSmoke"
    $psi.WorkingDirectory = $tempRoot
    $psi.UseShellExecute = $false
    $psi.RedirectStandardOutput = $true
    $psi.RedirectStandardError = $true
    $psi.CreateNoWindow = $true
    foreach ($variableName in @('LIVEKIT_LIB_PATH', 'JAVA_TOOL_OPTIONS', '_JAVA_OPTIONS', 'JDK_JAVA_OPTIONS')) {
        if ($psi.EnvironmentVariables.ContainsKey($variableName)) {
            $psi.EnvironmentVariables.Remove($variableName)
        }
    }
    Write-Host "Classpath: $runtimeClasspath"
    $process = New-Object System.Diagnostics.Process
    $process.StartInfo = $psi
    if (-not $process.Start()) {
        throw 'Failed to start packaged consumer JVM'
    }
    $stdoutTask = $process.StandardOutput.ReadToEndAsync()
    $stderrTask = $process.StandardError.ReadToEndAsync()
    if (-not $process.WaitForExit(120000)) {
        try { $process.Kill() } catch { }
        throw 'Packaged consumer JVM timed out after 120 seconds'
    }
    $process.WaitForExit()
    $stdout = $stdoutTask.Result
    $stderr = $stderrTask.Result
    if (-not [string]::IsNullOrWhiteSpace($stdout)) {
        Write-Host $stdout.Trim()
    }
    if (-not [string]::IsNullOrWhiteSpace($stderr)) {
        Write-Host $stderr.Trim()
    }
    if ($process.ExitCode -ne 0) {
        throw "Packaged consumer JVM exited with code $($process.ExitCode)"
    }
    if ($stdout -notmatch 'PACKAGED_CONSUMER_OK') {
        throw 'Packaged consumer JVM did not print PACKAGED_CONSUMER_OK'
    }
    $extracted = @(Get-ChildItem -LiteralPath $consumerTmp -Recurse -File -Filter $libraryName -ErrorAction SilentlyContinue)
    if ($extracted.Count -eq 0) {
        throw "Expected classpath extraction of $libraryName under $consumerTmp, but no cached library was found"
    }
    Write-Host "Extracted native library: $($extracted[0].FullName)"

    Write-Host '=== 6. Multi-profile native packaging verification (isolated temp build) ==='
    $multiRoot = Join-Path $tempRoot 'multi-build'
    $multiNatives = Join-Path $multiRoot 'livekit-rtc-natives'
    $multiStaging = Join-Path $multiNatives 'staging'
    New-Item -ItemType Directory -Force -Path $multiStaging | Out-Null
    Copy-Item -LiteralPath (Join-Path $root 'pom.xml') -Destination (Join-Path $multiRoot 'pom.xml') -Force
    Copy-Item -LiteralPath (Join-Path $root 'livekit-rtc-natives/pom.xml') -Destination (Join-Path $multiNatives 'pom.xml') -Force
    Copy-Item -LiteralPath (Join-Path $root 'livekit-rtc-natives/src') -Destination (Join-Path $multiNatives 'src') -Recurse -Force
    $currentInMulti = Join-Path $multiStaging $Platform
    New-Item -ItemType Directory -Force -Path $currentInMulti | Out-Null
    Copy-Item -LiteralPath $stagedLibrary -Destination (Join-Path $currentInMulti $libraryName) -Force
    foreach ($targetClassifier in ($AllClassifiers | Where-Object { $_ -ne $Platform })) {
        $dummyDir = Join-Path $multiStaging $targetClassifier
        New-Item -ItemType Directory -Force -Path $dummyDir | Out-Null
        $targetLibraryName = Get-NativeLibraryName -TargetPlatform $targetClassifier
        $dummyPath = Join-Path $dummyDir $targetLibraryName
        $dummyBytes = [System.Text.Encoding]::ASCII.GetBytes("dummy-native-$targetClassifier")
        [System.IO.File]::WriteAllBytes($dummyPath, $dummyBytes)
    }
    $allProfiles = ($AllClassifiers | ForEach-Object { "natives-$_" }) -join ','
    $multiPom = Join-Path $multiNatives 'pom.xml'
    Invoke-Checked -FilePath $mvnw -Arguments @(
        '-f',
        $multiPom,
        'package',
        '-DskipTests',
        "-P$allProfiles"
    ) -WorkingDirectory $multiRoot
    foreach ($classifier in $AllClassifiers) {
        $classifierJar = Join-Path $multiNatives "target/livekit-rtc-natives-$mvnVersion-$classifier.jar"
        if (-not (Test-Path -LiteralPath $classifierJar -PathType Leaf)) {
            throw "Multi-profile build did not produce classifier JAR: $classifierJar"
        }
        $classifierLibrary = Get-NativeLibraryName -TargetPlatform $classifier
        $classifierEntries = Get-ZipEntries -ZipPath $classifierJar
        $expectedClassifiedEntry = "META-INF/livekit-ffi/$classifier/$classifierLibrary"
        if ($classifierEntries -notcontains $expectedClassifiedEntry) {
            throw "Classifier JAR $classifierJar does not contain $expectedClassifiedEntry"
        }
        $nativeEntries = @($classifierEntries | Where-Object { $_ -match '\.(dll|so|dylib)$' })
        if ($nativeEntries.Count -ne 1) {
            throw "Classifier JAR $classifierJar must contain exactly one native entry, found: $($nativeEntries -join ', ')"
        }
    }
    Assert-NoNativeBinaries -JarPath (Join-Path $multiNatives "target/livekit-rtc-natives-$mvnVersion.jar") -Description 'Multi-profile unclassified natives'
    Assert-NoNativeBinaries -JarPath (Join-Path $multiNatives "target/livekit-rtc-natives-$mvnVersion-sources.jar") -Description 'Multi-profile natives sources'
    Assert-NoNativeBinaries -JarPath (Join-Path $multiNatives "target/livekit-rtc-natives-$mvnVersion-javadoc.jar") -Description 'Multi-profile natives javadoc'
    Write-Host 'Verified all 5 classifiers produce independent classified JARs with zero binaries in default/sources/javadoc JARs (isolated temp build)'
    Remove-ForeignClassifierJars -NativesTarget $realNativesTarget -CurrentPlatform $Platform
    $foreignLeftoverPattern = Get-ForeignClassifierPattern -CurrentPlatform $Platform
    $foreignLeftovers = @(Get-ChildItem -LiteralPath $realNativesTarget -Filter 'livekit-rtc-natives-*.jar' -File -ErrorAction SilentlyContinue |
        Where-Object { $_.Name -match $foreignLeftoverPattern })
    if ($foreignLeftovers.Count -gt 0) {
        throw "Real natives target still contains foreign classifier JARs: $($foreignLeftovers.Name -join ', ')"
    }
    Write-Host 'Confirmed real livekit-rtc-natives/target contains no dummy/foreign classifier JARs'

    $success = $true
    Write-Host 'PACKAGED_CONSUMER_VERIFICATION PASSED'
} finally {
    if (Test-Path -LiteralPath $stagingDir) {
        Remove-Item -LiteralPath $stagingDir -Recurse -Force -ErrorAction SilentlyContinue
        Write-Host "Removed staging directory: $stagingDir"
    }
    if (Test-Path -LiteralPath $tempRoot) {
        Remove-Item -LiteralPath $tempRoot -Recurse -Force -ErrorAction SilentlyContinue
    }
    $realNativesTargetCleanup = Join-Path $root 'livekit-rtc-natives/target'
    Remove-ForeignClassifierJars -NativesTarget $realNativesTargetCleanup -CurrentPlatform $Platform
    if (-not $success) {
        Write-Warning 'Packaged consumer verification did not complete successfully.'
    }
}
