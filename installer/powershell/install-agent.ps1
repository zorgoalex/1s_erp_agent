[CmdletBinding()]
param(
    [Parameter(Mandatory)][string]$PublishDirectory,
    [Parameter(Mandatory)][string]$ConfigPath,
    [string]$InstallDirectory = "$env:ProgramFiles\ErpOnecAgent",
    [string]$DataDirectory = "$env:ProgramData\ErpOnecAgent",
    [string]$ServiceName = "ErpOnecAgent",
    [switch]$SkipCredentialPrompt,
    [switch]$SkipStart
)
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

$identity = [Security.Principal.WindowsIdentity]::GetCurrent()
$principal = [Security.Principal.WindowsPrincipal]::new($identity)
if (-not $principal.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)) { throw 'Run this script from an elevated PowerShell session.' }
if (-not [Environment]::Is64BitOperatingSystem) { throw 'ErpOnecAgent supports Windows x64 only.' }
$publish = (Resolve-Path -LiteralPath $PublishDirectory).Path
$config = (Resolve-Path -LiteralPath $ConfigPath).Path
$sourceExe = Join-Path $publish 'ErpOnecAgent.exe'
if (-not (Test-Path -LiteralPath $sourceExe -PathType Leaf)) { throw "ErpOnecAgent.exe was not found in $publish" }

New-Item -ItemType Directory -Force -Path $InstallDirectory,$DataDirectory | Out-Null
foreach ($child in 'data','data\backups','spool\creating','spool\ready','spool\acknowledged','spool\quarantine','logs','diagnostics','config','updates','secrets') {
    New-Item -ItemType Directory -Force -Path (Join-Path $DataDirectory $child) | Out-Null
}

$existing = Get-Service -Name $ServiceName -ErrorAction SilentlyContinue
if ($existing -and $existing.Status -ne 'Stopped') { Stop-Service -Name $ServiceName -Force; $existing.WaitForStatus('Stopped',[TimeSpan]::FromSeconds(30)) }
Get-ChildItem -LiteralPath $publish -Force | Copy-Item -Destination $InstallDirectory -Recurse -Force
# Release update model: the install directory keeps the shipped appsettings.json (defaults,
# replaced by every update); the operator-reviewed site values go to the site file outside it,
# which updates never touch (update-agent.ps1). The agent reads the site file from its default
# location, so a non-default DataDirectory here does not move it.
$siteConfig = Join-Path $env:ProgramData 'ErpOnecAgent\config\appsettings.site.json'
New-Item -ItemType Directory -Force -Path (Split-Path -Parent $siteConfig) | Out-Null
Copy-Item -LiteralPath $config -Destination $siteConfig -Force

$exe = Join-Path $InstallDirectory 'ErpOnecAgent.exe'
if (-not $existing) {
    & sc.exe create $ServiceName binPath= ('"' + $exe + '"') start= delayed-auto obj= "NT SERVICE\$ServiceName" | Out-Null
    if ($LASTEXITCODE -ne 0) { throw 'Failed to register the Windows service.' }
}
& sc.exe config $ServiceName start= delayed-auto obj= "NT SERVICE\$ServiceName" | Out-Null
& sc.exe failure $ServiceName reset= 86400 actions= restart/60000/restart/60000/restart/60000 | Out-Null
& sc.exe failureflag $ServiceName 1 | Out-Null
# 'unrestricted', not 'restricted': a restricted service token cannot use the ERP client
# certificate's private key through Windows key isolation (TLS fails with 0x8009030E, found on
# stage 2026-10-01). The service still runs as its own low-privilege virtual account with a
# service SID; files are granted to that SID explicitly below.
& sc.exe sidtype $ServiceName unrestricted | Out-Null

# Well-known SIDs, not names: group names are localized (e.g. "Администраторы" on Russian Windows)
# and an unmapped name makes icacls change nothing at all.
& icacls.exe $DataDirectory /inheritance:r /grant:r "*S-1-5-18:(OI)(CI)F" "*S-1-5-32-544:(OI)(CI)F" "NT SERVICE\${ServiceName}:(OI)(CI)M" | Out-Null
if ($LASTEXITCODE -ne 0) { throw "Setting the ACL of $DataDirectory failed." }
& icacls.exe $InstallDirectory /inheritance:r /grant:r "*S-1-5-18:(OI)(CI)F" "*S-1-5-32-544:(OI)(CI)F" "NT SERVICE\${ServiceName}:(OI)(CI)RX" | Out-Null
if ($LASTEXITCODE -ne 0) { throw "Setting the ACL of $InstallDirectory failed." }

# The ERP client certificate (LocalMachine\My) must be usable by the service account: grant it read
# on the certificate's private key file. Without it TLS fails with 0x8009030E under the service.
$siteJson = Get-Content -LiteralPath $config -Raw | ConvertFrom-Json
if ($siteJson.Erp.RequireClientCertificate -ne $false -and $siteJson.Erp.ClientCertificateThumbprint) {
    $thumbprint = ([string]$siteJson.Erp.ClientCertificateThumbprint) -replace '\s', ''
    $cert = Get-Item -LiteralPath "Cert:\LocalMachine\My\$thumbprint" -ErrorAction SilentlyContinue
    if (-not $cert) { throw "ERP client certificate $thumbprint is not in LocalMachine\My." }
    $key = [Security.Cryptography.X509Certificates.RSACertificateExtensions]::GetRSAPrivateKey($cert)
    if (-not $key) { $key = [Security.Cryptography.X509Certificates.ECDsaCertificateExtensions]::GetECDsaPrivateKey($cert) }
    if (-not $key) { throw "ERP client certificate $thumbprint has no accessible private key." }
    $keyFile = if ($key -is [Security.Cryptography.RSACng] -or $key -is [Security.Cryptography.ECDsaCng]) {
        Join-Path "$env:ProgramData\Microsoft\Crypto\Keys" $key.Key.UniqueName
    } else {
        Join-Path "$env:ProgramData\Microsoft\Crypto\RSA\MachineKeys" $cert.PrivateKey.CspKeyContainerInfo.UniqueKeyContainerName
    }
    & icacls.exe $keyFile /grant "NT SERVICE\${ServiceName}:R" | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "Granting the service read access to the certificate key ($keyFile) failed." }
}

Push-Location $InstallDirectory
try {
    & $exe --migrate
    if ($LASTEXITCODE -ne 0) { throw 'SQLite migration failed.' }
    if (-not $SkipCredentialPrompt) { & $exe --store-onec-credential; if ($LASTEXITCODE -ne 0) { throw 'Credential storage failed.' } }
    & $exe --validate-config
    if ($LASTEXITCODE -ne 0) { throw 'Configuration validation failed.' }
} finally { Pop-Location }

if (-not $SkipStart) {
    Start-Service -Name $ServiceName
    (Get-Service -Name $ServiceName).WaitForStatus('Running',[TimeSpan]::FromSeconds(30))
}
Write-Host "Installed $ServiceName. Data is stored in $DataDirectory"
