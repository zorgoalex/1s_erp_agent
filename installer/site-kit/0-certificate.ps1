# Optional early step on a new site: only the ERP client certificate, before the 1C base is published.
# Lets ERP register the agent ahead of time. Run from an elevated PowerShell in this folder. Nothing to type.
# Safe to run again: it does not create a second certificate. Step 1 later reuses the same certificate.
$ErrorActionPreference = 'Stop'
$site = Join-Path $PSScriptRoot 'appsettings.site.json'
. (Join-Path $PSScriptRoot 'site-env.ps1')
Initialize-SiteFile $site
& (Join-Path $PSScriptRoot 'scripts\prepare-site.ps1') -SiteConfig $site -CredentialDirectory $PSScriptRoot -CertificateOnly
