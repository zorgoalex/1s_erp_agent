# Step 2 on a new site, after ERP has registered the agent's certificate: installs the agent and starts it.
# Run from an elevated PowerShell in this folder. Nothing to type. Safe to run again after a failed check.
$ErrorActionPreference = 'Stop'
$package = Get-ChildItem -LiteralPath $PSScriptRoot -Filter 'ErpOnecAgent-*-win-x64.zip' | Sort-Object LastWriteTime | Select-Object -Last 1
if (-not $package) { throw "No ErpOnecAgent-*-win-x64.zip in $PSScriptRoot." }
& (Join-Path $PSScriptRoot 'scripts\install-site.ps1') -Package $package.FullName -SiteConfig (Join-Path $PSScriptRoot 'appsettings.site.json') -CredentialDirectory (Join-Path $PSScriptRoot 'users')
