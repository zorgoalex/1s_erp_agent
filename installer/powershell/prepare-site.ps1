<#
.SYNOPSIS
Prepares a new site before install-site.ps1: creates the ERP client certificate and fills the site file.

.DESCRIPTION
Nothing to type. In one run:
  1. creates the agent's mTLS client certificate in Cert:\LocalMachine\My (private key non-exportable; it
     never leaves this computer) unless the site file already names a certificate that exists here;
  2. writes its thumbprint to Erp:ClientCertificateThumbprint of the site file;
  3. reads the identity of the 1C base (GET <CommandApiBaseUrl>/identity with the read credential) and
     writes OneC:SourceBinding (DatabaseId, ExportEpoch, Environment, ODataEndpoint) to the site file;
  4. prints what ERP needs to register the agent: the path of the PUBLIC certificate (PEM), its SHA-256
     fingerprint and the identity. None of these is secret.

Run it again after any correction: it does not create a second certificate.

.EXAMPLE
powershell -ExecutionPolicy Bypass -File prepare-site.ps1 -SiteConfig D:\ErpOnecAgent\appsettings.site.json -CredentialDirectory D:\ErpOnecAgent\users
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory)][string]$SiteConfig,
    [Parameter(Mandatory)][string]$CredentialDirectory,
    [string]$ReadUserFile = 'ERPIntegration_ODataRead.credential.clixml',
    # Only the certificate part: ERP can register the agent before the 1C base is ready.
    [switch]$CertificateOnly
)
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

function Step([string]$text) { Write-Host ("[{0:HH:mm:ss}] {1}" -f (Get-Date), $text) }

$principal = [Security.Principal.WindowsPrincipal]::new([Security.Principal.WindowsIdentity]::GetCurrent())
if (-not $principal.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)) { throw 'Run this script from an elevated PowerShell session.' }
$sitePath = (Resolve-Path -LiteralPath $SiteConfig).Path
$outputDirectory = Split-Path -Parent $sitePath
$site = Get-Content -LiteralPath $sitePath -Raw -Encoding UTF8 | ConvertFrom-Json
$agentId = [string]$site.Agent.AgentId
if (-not $agentId) { throw 'Agent:AgentId is not set in the site file.' }

# ---------- 1-2. Certificate ----------
$thumbprint = ([string]$site.Erp.ClientCertificateThumbprint) -replace '\s', ''
$certificate = if ($thumbprint -match '^[0-9A-Fa-f]{40}$') { Get-Item -LiteralPath "Cert:\LocalMachine\My\$thumbprint" -ErrorAction SilentlyContinue }
# A certificate created by an earlier run that stopped before the site file was written (for example
# while 1C was not ready yet) is reused: ERP may already have its fingerprint.
if (-not $certificate) {
    $certificate = Get-ChildItem -LiteralPath 'Cert:\LocalMachine\My' | Where-Object { $_.Subject -eq "CN=erp-onec-agent $agentId" -and $_.NotAfter -gt (Get-Date) } | Sort-Object NotBefore | Select-Object -Last 1
}
$pemPath = Join-Path $outputDirectory "agent-$agentId.pem"
if ($certificate) { Step "Using the client certificate that is already here: $($certificate.Thumbprint)" }
else {
    Step "Creating the client certificate for $agentId"
    & (Join-Path $PSScriptRoot 'new-agent-certificate.ps1') -AgentId $agentId -OutputDirectory $outputDirectory | Out-Null
    $certificate = Get-ChildItem -LiteralPath 'Cert:\LocalMachine\My' | Where-Object Subject -eq "CN=erp-onec-agent $agentId" | Sort-Object NotBefore | Select-Object -Last 1
    if (-not $certificate) { throw 'The certificate was not created.' }
}
$site.Erp.ClientCertificateThumbprint = $certificate.Thumbprint
# Saved at once: the certificate part is complete even if the 1C part below cannot be done yet.
[IO.File]::WriteAllText($sitePath, ($site | ConvertTo-Json -Depth 20), [Text.UTF8Encoding]::new($false))
if (-not (Test-Path -LiteralPath $pemPath)) {
    $base64 = [Convert]::ToBase64String($certificate.RawData, [Base64FormattingOptions]::InsertLineBreaks)
    Set-Content -LiteralPath $pemPath -Value "-----BEGIN CERTIFICATE-----`n$base64`n-----END CERTIFICATE-----" -Encoding ascii
}
$sha = [Security.Cryptography.SHA256]::Create()
try { $fingerprint = [BitConverter]::ToString($sha.ComputeHash($certificate.RawData)).Replace('-', '') } finally { $sha.Dispose() }

# What ERP needs to register the agent is known already: print and save it before touching 1C.
$summary = Join-Path $outputDirectory 'for-erp.txt'
Set-Content -LiteralPath $summary -Encoding ascii -Value @(
    "AgentId=$agentId", "SiteId=$($site.Agent.SiteId)", "CertificateSha256=$fingerprint",
    "CertificateValidUntilUtc=$($certificate.NotAfter.ToUniversalTime().ToString('o'))")
Step "Certificate ready. For ERP: $pemPath and $summary (SHA-256 $fingerprint)"
if ($CertificateOnly) { Step 'Stopped after the certificate (-CertificateOnly). Run again without it when the 1C base is published.'; return }

# ---------- 3. Identity of the 1C base ----------
Step 'Reading the identity of the 1C base'
$credential = Import-Clixml -LiteralPath (Join-Path (Resolve-Path -LiteralPath $CredentialDirectory).Path $ReadUserFile)
$network = $credential.GetNetworkCredential()
$basic = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes($network.UserName + ':' + $network.Password))
$identityUrl = ([string]$site.OneC.CommandApiBaseUrl).TrimEnd('/') + '/identity'
# The first request to a freshly published 1C base can take more than a minute (it starts the base).
$identity = Invoke-RestMethod -Uri $identityUrl -Headers @{ Authorization = "Basic $basic" } -TimeoutSec 300 -UseBasicParsing
if ([string]$identity.state -ne 'ready') { throw "The 1C base identity is not initialised (state '$($identity.state)'). The 1C side must initialise it first." }
$binding = [pscustomobject]@{
    DatabaseId = [string]$identity.databaseId
    ExportEpoch = [string]$identity.exportEpoch
    Environment = [string]$identity.environment
    ODataEndpoint = [string]$site.OneC.ODataBaseUrl
}
if ($site.OneC.PSObject.Properties['SourceBinding']) { $site.OneC.SourceBinding = $binding } else { $site.OneC | Add-Member -NotePropertyName SourceBinding -NotePropertyValue $binding }

# UTF-8 without BOM: the agent reads the file as JSON.
[IO.File]::WriteAllText($sitePath, ($site | ConvertTo-Json -Depth 20), [Text.UTF8Encoding]::new($false))

Step "Site file updated: $sitePath"
Write-Host ''
Write-Host 'For ERP (nothing here is secret):'
Write-Host "  AgentId / SiteId:     $agentId / $($site.Agent.SiteId)"
Write-Host "  Public certificate:   $pemPath"
Write-Host "  SHA-256 fingerprint:  $fingerprint"
Write-Host "  Valid until (UTC):    $($certificate.NotAfter.ToUniversalTime().ToString('o'))"
Write-Host "  1C databaseId:        $($binding.DatabaseId)"
Write-Host "  1C exportEpoch:       $($binding.ExportEpoch)"
Write-Host "  1C environment:       $($binding.Environment)"
Set-Content -LiteralPath $summary -Encoding ascii -Value @(
    "AgentId=$agentId", "SiteId=$($site.Agent.SiteId)", "CertificateSha256=$fingerprint",
    "CertificateValidUntilUtc=$($certificate.NotAfter.ToUniversalTime().ToString('o'))",
    "DatabaseId=$($binding.DatabaseId)", "ExportEpoch=$($binding.ExportEpoch)", "Environment=$($binding.Environment)")
Write-Host "  The same values are saved to: $summary"
