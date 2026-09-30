[CmdletBinding()]
param(
    [Parameter(Mandatory)][string]$PublishDirectory,
    [string]$InstallDirectory = "$env:ProgramFiles\ErpOnecAgent",
    [string]$ServiceName = 'ErpOnecAgent'
)
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest
$publish = (Resolve-Path -LiteralPath $PublishDirectory).Path
$service = Get-Service -Name $ServiceName -ErrorAction Stop
$wasRunning = $service.Status -eq 'Running'
if ($wasRunning) { Stop-Service -Name $ServiceName; $service.WaitForStatus('Stopped',[TimeSpan]::FromSeconds(30)) }
# With a site file (release update model) the install directory's appsettings.json is the shipped
# defaults and is repaired too; a site installed before that model keeps its values there.
$siteConfig = Join-Path $env:ProgramData 'ErpOnecAgent/config/appsettings.site.json'
$keep = if (Test-Path -LiteralPath $siteConfig) { '' } else { 'appsettings.json' }
Get-ChildItem -LiteralPath $publish -File | Where-Object Name -ne $keep | Copy-Item -Destination $InstallDirectory -Force
if ($wasRunning) { Start-Service -Name $ServiceName; (Get-Service -Name $ServiceName).WaitForStatus('Running',[TimeSpan]::FromSeconds(30)) }
Write-Host 'Binary repair completed; configuration and ProgramData were preserved.'

