<#
.SYNOPSIS
Updates an installed ErpOnecAgent to a new release in place, with automatic rollback.

.DESCRIPTION
Release update model: the install directory holds only the release (binaries and the shipped
appsettings.json with defaults); the site's own values live in
%ProgramData%\ErpOnecAgent\config\appsettings.site.json and are never touched by an update. A new
release therefore only replaces the install directory and restarts the service; settings it
introduces take their shipped defaults.

Steps: check the package -> stop the service -> keep a copy of the current release and database ->
replace the release -> --migrate -> --validate-config -> start -> wait for the first AGENT_HEALTH
of the new version. Any failure rolls back: the previous release is restored, the database copy
too when the update changed the schema, and the service is started again on the old release.

A site installed before this model kept its values in the install directory's appsettings.json;
on the first update that file becomes the site file (one time, before anything is replaced).

.EXAMPLE
powershell -ExecutionPolicy Bypass -File update-agent.ps1 -Package D:\releases\ErpOnecAgent-1.1.0-win-x64.zip
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory)][string]$Package,
    [string]$InstallDirectory = "$env:ProgramFiles\ErpOnecAgent",
    [string]$DataDirectory = "$env:ProgramData\ErpOnecAgent",
    [string]$SiteConfigPath,
    [string]$ServiceName = 'ErpOnecAgent',
    [int]$HealthTimeoutSeconds = 240,
    # The new version must open an ERP session (ERP_SESSION_STARTED) - proof that mTLS, identity and
    # version are accepted. Pass -RequireErpSession:$false only when ERP is known to be down.
    [bool]$RequireErpSession = $true,
    [switch]$AllowDowngrade
)
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

function Step([string]$text) { Write-Host ("[{0:HH:mm:ss}] {1}" -f (Get-Date), $text) }

function Invoke-Agent([string]$exe, [string[]]$arguments) {
    Push-Location (Split-Path -Parent $exe)
    # Windows PowerShell turns a native command's stderr into errors, which 'Stop' would throw.
    $ErrorActionPreference = 'Continue'
    try {
        $lines = @(& $exe @arguments 2>&1 | ForEach-Object { "$_" } | Where-Object { $_.Trim() })
        # The answer is the last line; anything before it is console logging.
        return [pscustomobject]@{ Code = $LASTEXITCODE; Output = $(if ($lines.Count) { $lines[-1].Trim() } else { '' }); All = ($lines -join [Environment]::NewLine) }
    } finally { Pop-Location }
}

function Stop-Agent {
    $service = Get-Service -Name $ServiceName
    if ($service.Status -ne 'Stopped') {
        Stop-Service -Name $ServiceName -Force
        $service.WaitForStatus('Stopped', [TimeSpan]::FromSeconds(90))
    }
    # 'Stopped' is reported before the process has exited and released its files (stage 2026-12-25:
    # clrjit.dll still locked when the release was replaced). Wait for every agent process to end.
    $exe = Join-Path $InstallDirectory 'ErpOnecAgent.exe'
    $deadline = (Get-Date).AddSeconds(60)
    while ((Get-Date) -lt $deadline) {
        $running = @(Get-CimInstance Win32_Process -Filter "Name='ErpOnecAgent.exe'" | Where-Object { $_.ExecutablePath -and $_.ExecutablePath -ieq $exe })
        if (-not $running.Count) { return }
        Start-Sleep -Seconds 2
    }
    throw "ErpOnecAgent.exe is still running 60 s after the service stopped."
}

function Copy-Release([string]$from, [string]$to) {
    # A file can stay locked a few seconds after the process ended (antivirus scan): retry before giving up.
    for ($attempt = 1; ; $attempt++) {
        try { Get-ChildItem -LiteralPath $to -Force | Remove-Item -Recurse -Force; break }
        catch { if ($attempt -ge 10) { throw }; Start-Sleep -Seconds 3 }
    }
    Get-ChildItem -LiteralPath $from -Force | Copy-Item -Destination $to -Recurse -Force
}

# .NET directly rather than Get-FileHash, which a damaged PSModulePath can hide.
function Get-Sha256([string]$path) {
    $sha = [Security.Cryptography.SHA256]::Create()
    $stream = [IO.File]::OpenRead($path)
    try { return -join ($sha.ComputeHash($stream) | ForEach-Object { $_.ToString('x2') }) } finally { $stream.Dispose(); $sha.Dispose() }
}

function Get-DatabaseFiles([string]$dataRoot) {
    Get-ChildItem -LiteralPath (Join-Path $dataRoot 'data') -File -Filter 'agent.db*' -ErrorAction SilentlyContinue
}

$principal = [Security.Principal.WindowsPrincipal]::new([Security.Principal.WindowsIdentity]::GetCurrent())
if (-not $principal.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)) { throw 'Run this script from an elevated PowerShell session.' }
$null = Get-Service -Name $ServiceName
$installedExe = Join-Path $InstallDirectory 'ErpOnecAgent.exe'
if (-not (Test-Path -LiteralPath $installedExe -PathType Leaf)) { throw "No installed agent at $InstallDirectory; use install-agent.ps1 for a first installation." }
if (-not $SiteConfigPath) { $SiteConfigPath = Join-Path $DataDirectory 'config\appsettings.site.json' }

# ---------- 1. Unpack and check the package ----------
$stamp = (Get-Date).ToUniversalTime().ToString('yyyyMMdd-HHmmss')
$work = Join-Path $DataDirectory "updates\$stamp"
New-Item -ItemType Directory -Force -Path $work | Out-Null
$packagePath = (Resolve-Path -LiteralPath $Package).Path
if ((Get-Item -LiteralPath $packagePath).PSIsContainer) { $unpacked = $packagePath }
else {
    Step "Unpacking $packagePath"
    $unpacked = Join-Path $work 'package'
    Add-Type -AssemblyName System.IO.Compression.FileSystem
    [IO.Compression.ZipFile]::ExtractToDirectory($packagePath, $unpacked)
}
$release = if (Test-Path -LiteralPath (Join-Path $unpacked 'ErpOnecAgent.exe')) { $unpacked } else { Join-Path $unpacked 'app' }
$newExe = Join-Path $release 'ErpOnecAgent.exe'
if (-not (Test-Path -LiteralPath $newExe -PathType Leaf)) { throw "ErpOnecAgent.exe was not found in the package (expected at its root or in app\)." }

$sums = Join-Path $unpacked 'SHA256SUMS.txt'
if (Test-Path -LiteralPath $sums) {
    Step 'Checking SHA256SUMS.txt'
    foreach ($line in Get-Content -LiteralPath $sums) {
        if (-not $line.Trim()) { continue }
        $hash, $relative = $line -split '  ', 2
        $file = Join-Path $release ($relative -replace '/', '\')
        if (-not (Test-Path -LiteralPath $file -PathType Leaf)) { throw "Package file missing: $relative" }
        if ((Get-Sha256 $file) -ne $hash.ToLowerInvariant()) { throw "Package file damaged: $relative" }
    }
} else { Write-Warning 'The package has no SHA256SUMS.txt; its files are not checked.' }

$oldVersion = (Invoke-Agent $installedExe @('--version')).Output
$newVersion = (Invoke-Agent $newExe @('--version')).Output
Step "Installed $oldVersion -> package $newVersion"
if (-not $AllowDowngrade -and [version]$newVersion -lt [version]$oldVersion) { throw "The package ($newVersion) is older than the installed agent ($oldVersion); pass -AllowDowngrade to install it anyway." }

# ---------- 2. Site configuration (one-time move of a pre-model install) ----------
if (-not (Test-Path -LiteralPath $SiteConfigPath)) {
    $legacy = Join-Path $InstallDirectory 'appsettings.json'
    $legacyJson = Get-Content -LiteralPath $legacy -Raw | ConvertFrom-Json
    if ($legacyJson.Agent.AgentId -and $legacyJson.Agent.AgentId -ne 'CHANGE-ME') {
        Step "Moving the site values from $legacy to $SiteConfigPath (one time)"
        New-Item -ItemType Directory -Force -Path (Split-Path -Parent $SiteConfigPath) | Out-Null
        Copy-Item -LiteralPath $legacy -Destination $SiteConfigPath
    } else { throw "No site configuration at $SiteConfigPath and the installed appsettings.json holds no site values." }
}
$siteJson = Get-Content -LiteralPath $SiteConfigPath -Raw | ConvertFrom-Json
$agentData = if ($siteJson.PSObject.Properties['Agent'] -and $siteJson.Agent.PSObject.Properties['DataDirectory'] -and $siteJson.Agent.DataDirectory) { $siteJson.Agent.DataDirectory } else { $DataDirectory }
# The default site file location is found by the agent itself; any other one is named explicitly.
$defaultSite = Join-Path $env:ProgramData 'ErpOnecAgent\config\appsettings.site.json'
$siteArgs = if ([IO.Path]::GetFullPath($SiteConfigPath) -ieq [IO.Path]::GetFullPath($defaultSite)) { @() } else { @("--SiteConfigPath=$SiteConfigPath") }

# ---------- 3. Stop and keep a copy of the current state ----------
# Asked of the NEW release (still in the package, read-only): an older release does not know
# --schema-version and would start as a second agent instead.
$oldSchema = Invoke-Agent $newExe (@('--schema-version') + $siteArgs)
if ($oldSchema.Code -ne 0) { throw "Reading the database schema version failed: $($oldSchema.All)" }
Step 'Stopping the service'
Stop-Agent
$rollback = Join-Path $work 'rollback'
New-Item -ItemType Directory -Force -Path "$rollback\app", "$rollback\db" | Out-Null
Step "Keeping the current release and database in $rollback"
Get-ChildItem -LiteralPath $InstallDirectory -Force | Copy-Item -Destination "$rollback\app" -Recurse -Force
Get-DatabaseFiles $agentData | Copy-Item -Destination "$rollback\db" -Force

$schemaChanged = $false
function Undo([string]$reason) {
    Write-Warning "Update failed: $reason. Rolling back to $oldVersion."
    try { Stop-Agent } catch { Write-Warning "Stopping the service: $_" }
    Copy-Release "$rollback\app" $InstallDirectory
    if ($script:schemaChanged) {
        Step 'The update changed the database schema: restoring the database copy'
        Get-DatabaseFiles $agentData | Remove-Item -Force
        Get-ChildItem -LiteralPath "$rollback\db" -File | Copy-Item -Destination (Join-Path $agentData 'data') -Force
    }
    Start-Service -Name $ServiceName
    (Get-Service -Name $ServiceName).WaitForStatus('Running', [TimeSpan]::FromSeconds(60))
    Write-Warning "Rolled back; the service runs $oldVersion. Details: $work"
    exit 1
}

# ---------- 4. Replace, migrate, validate ----------
try {
    Step 'Replacing the release'
    Copy-Release $release $InstallDirectory
    $migrate = Invoke-Agent $installedExe (@('--migrate') + $siteArgs)
    $newSchema = Invoke-Agent $installedExe (@('--schema-version') + $siteArgs)
    $schemaChanged = $newSchema.Output -ne $oldSchema.Output
    if ($migrate.Code -ne 0) { $schemaChanged = $true; Undo "--migrate: $($migrate.All)" }
    Step "Database schema $($oldSchema.Output) -> $($newSchema.Output)"
    $validate = Invoke-Agent $installedExe (@('--validate-config') + $siteArgs)
    if ($validate.Code -ne 0) { Undo "--validate-config: $($validate.All)" }
} catch { Undo $_.Exception.Message }

# ---------- 5. Start and wait for the new version's health ----------
$started = [DateTimeOffset]::UtcNow
Step 'Starting the service'
try {
    Start-Service -Name $ServiceName
    (Get-Service -Name $ServiceName).WaitForStatus('Running', [TimeSpan]::FromSeconds(60))
} catch { Undo "service start: $($_.Exception.Message)" }
$processId = (Get-CimInstance Win32_Service -Filter "Name='$ServiceName'").ProcessId

$deadline = $started.AddSeconds($HealthTimeoutSeconds)
$health = $null
$session = $false
while ((-not $health -or ($RequireErpSession -and -not $session)) -and [DateTimeOffset]::UtcNow -lt $deadline) {
    Start-Sleep -Seconds 10
    $current = Get-CimInstance Win32_Service -Filter "Name='$ServiceName'"
    if ($current.State -ne 'Running' -or $current.ProcessId -ne $processId) { Undo 'the service stopped or restarted after the start' }
    $log = Get-ChildItem -LiteralPath (Join-Path $agentData 'logs') -Filter 'agent-*.json' -ErrorAction SilentlyContinue | Sort-Object LastWriteTime | Select-Object -Last 1
    if (-not $log) { continue }
    # The agent keeps its log open for writing: read it with shared access.
    $stream = [IO.FileStream]::new($log.FullName, [IO.FileMode]::Open, [IO.FileAccess]::Read, [IO.FileShare]::ReadWrite)
    $reader = [IO.StreamReader]::new($stream)
    try {
        while ($null -ne ($line = $reader.ReadLine())) {
            if ($line.IndexOf('AGENT_HEALTH', [StringComparison]::Ordinal) -lt 0 -and $line.IndexOf('ERP_SESSION_STARTED', [StringComparison]::Ordinal) -lt 0 -and $line.IndexOf('"Fatal"', [StringComparison]::Ordinal) -lt 0) { continue }
            try { $entry = $line | ConvertFrom-Json } catch { continue }
            if ([DateTimeOffset]::Parse($entry.Timestamp) -lt $started) { continue }
            if ($entry.Level -eq 'Fatal') { $reader.Dispose(); Undo "the agent logged a fatal error: $($entry.MessageTemplate)" }
            if ([string]$entry.MessageTemplate -like 'AGENT_HEALTH*') { $health = $entry.Properties }
            if ([string]$entry.MessageTemplate -like 'ERP_SESSION_STARTED*') { $session = $true }
        }
    } finally { $reader.Dispose() }
}
if (-not $health) { Undo "no AGENT_HEALTH within $HealthTimeoutSeconds s" }
if ($RequireErpSession -and -not $session) { Undo "no ERP session (ERP_SESSION_STARTED) within $HealthTimeoutSeconds s - check the ERP connection and the client certificate" }
if ($health.State -in 'Fatal', 'IncompatibleVersion') { Undo "the new version reports $($health.State) ($($health.Reason))" }

Step "Updated $oldVersion -> $newVersion. Health: $($health.State) ($($health.Reason)). Rollback copy kept in $rollback"
if ($health.State -ne 'Healthy') { Write-Warning "The agent runs but is $($health.State); check the reason above. Rollback remains possible with the copy in $rollback." }
exit 0
