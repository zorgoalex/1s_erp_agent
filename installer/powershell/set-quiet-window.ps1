<#
.SYNOPSIS
Sets OneC:QuietWindowLocal in the site file of an installed agent and, optionally, updates the agent in the same run.

.DESCRIPTION
The quiet window is a daily interval of this computer's LOCAL time ("HH:mm-HH:mm") in which the agent sends nothing to
1C (agent 1.3.10 or newer). The value goes to the site file, which updates never touch; the previous file is kept next
to it with the suffix .before-quiet-window. With -Package the agent is then updated from that package by
update-agent.ps1, which restarts the service so the setting takes effect. Without -Package the service is restarted.

Run from an elevated PowerShell. Nothing to type.

.EXAMPLE
powershell -ExecutionPolicy Bypass -File set-quiet-window.ps1 -Window 04:45-05:15 -Package D:\1C_agent\ErpOnecAgent\ErpOnecAgent-1.3.10-win-x64.zip
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory)][string]$Window,
    [string]$Package,
    [string]$SiteConfigPath = (Join-Path $env:ProgramData 'ErpOnecAgent\config\appsettings.site.json'),
    [string]$ServiceName = 'ErpOnecAgent'
)
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

$principal = [Security.Principal.WindowsPrincipal]::new([Security.Principal.WindowsIdentity]::GetCurrent())
if (-not $principal.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)) { throw 'Run this script from an elevated PowerShell session.' }
if ($Window -notmatch '^([01]\d|2[0-3]):[0-5]\d-([01]\d|2[0-3]):[0-5]\d$') { throw "The window must be HH:mm-HH:mm, got '$Window'." }
if (($Window -split '-')[0] -eq ($Window -split '-')[1]) { throw 'The window must have different ends.' }
if (-not (Test-Path -LiteralPath $SiteConfigPath -PathType Leaf)) { throw "Site file not found: $SiteConfigPath" }
if ($Package -and -not (Test-Path -LiteralPath $Package -PathType Leaf)) { throw "Package not found: $Package" }

Copy-Item -LiteralPath $SiteConfigPath -Destination ($SiteConfigPath + '.before-quiet-window') -Force
$json = Get-Content -LiteralPath $SiteConfigPath -Raw -Encoding UTF8 | ConvertFrom-Json
if ($json.OneC.PSObject.Properties['QuietWindowLocal']) { $json.OneC.QuietWindowLocal = $Window }
else { $json.OneC | Add-Member -NotePropertyName QuietWindowLocal -NotePropertyValue $Window }
# UTF-8 without BOM: the agent reads the file as JSON.
[IO.File]::WriteAllText($SiteConfigPath, ($json | ConvertTo-Json -Depth 20), [Text.UTF8Encoding]::new($false))
Write-Host "Quiet window $Window written to $SiteConfigPath (previous file: $SiteConfigPath.before-quiet-window)"

if ($Package) {
    $packagePath = (Resolve-Path -LiteralPath $Package).Path
    # update-agent.ps1: the one next to this script, otherwise the one shipped inside the package itself.
    $updater = Join-Path $PSScriptRoot 'update-agent.ps1'
    if (-not (Test-Path -LiteralPath $updater -PathType Leaf)) {
        $temp = Join-Path ([IO.Path]::GetTempPath()) ('ErpOnecAgent-updater-' + [Guid]::NewGuid().ToString('N'))
        New-Item -ItemType Directory -Force -Path $temp | Out-Null
        Add-Type -AssemblyName System.IO.Compression.FileSystem
        $zip = [IO.Compression.ZipFile]::OpenRead($packagePath)
        try {
            $entry = $zip.Entries | Where-Object { $_.FullName.Replace('\', '/') -eq 'scripts/update-agent.ps1' } | Select-Object -First 1
            if (-not $entry) { throw 'The package has no scripts/update-agent.ps1.' }
            $updater = Join-Path $temp 'update-agent.ps1'
            [IO.Compression.ZipFileExtensions]::ExtractToFile($entry, $updater, $true)
        } finally { $zip.Dispose() }
    }
    & powershell.exe -NoProfile -ExecutionPolicy Bypass -File $updater -Package $packagePath
    exit $LASTEXITCODE
}
Restart-Service -Name $ServiceName -Force
(Get-Service -Name $ServiceName).WaitForStatus('Running', [TimeSpan]::FromSeconds(60))
Write-Host "Service $ServiceName restarted."
