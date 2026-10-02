# Step 1 on a new site: creates the ERP client certificate, reads the 1C base identity, fills the site file.
# Run from an elevated PowerShell in this folder. Nothing to type. Safe to run again.
$ErrorActionPreference = 'Stop'
$site = Join-Path $PSScriptRoot 'appsettings.site.json'
if (-not (Test-Path -LiteralPath $site)) { Copy-Item -LiteralPath (Join-Path $PSScriptRoot 'appsettings.site.production.json') -Destination $site }
if ((Get-Content -LiteralPath $site -Raw) -match '/PUBLICATION/') { throw "Replace PUBLICATION in $site with the name of the 1C web publication first." }
& (Join-Path $PSScriptRoot 'scripts\prepare-site.ps1') -SiteConfig $site -CredentialDirectory (Join-Path $PSScriptRoot 'users')
