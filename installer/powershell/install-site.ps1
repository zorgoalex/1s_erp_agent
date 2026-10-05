<#
.SYNOPSIS
First installation of ErpOnecAgent on a site from a release package, with nothing to type.

.DESCRIPTION
One command for a new site (production): checks the package, installs the release and the Windows
service, stores both 1C passwords from credential files, checks 1C and ERP, starts the service and
waits for the ERP session. Nothing is asked interactively and no password appears on a command line
or on the screen.

Before running:
  1. The ERP client certificate (with its private key) is in Cert:\LocalMachine\My.
  2. The site file (appsettings.site.json) holds this site's Agent, Erp and OneC values, including the
     certificate thumbprint and OneC:SourceBinding.
  3. -CredentialDirectory holds ERPIntegration_ODataRead.credential.clixml and
     ERPIntegration_Command.credential.clixml, created by Export-Clixml ON THIS COMPUTER BY THE SAME
     WINDOWS USER who runs this script (such a file cannot be read by anyone else).

Steps: check the package -> store the two passwords -> install-agent.ps1 (release, service, ACL,
certificate key access, database, configuration check) -> --test-onec -> --test-erp -> start ->
wait for ERP_SESSION_STARTED. A failed check stops BEFORE the service is started; the service is
left installed and stopped, and the script can simply be run again.

.EXAMPLE
powershell -ExecutionPolicy Bypass -File install-site.ps1 -Package D:\ErpOnecAgent\ErpOnecAgent-1.3.5-win-x64.zip -SiteConfig D:\ErpOnecAgent\appsettings.site.json -CredentialDirectory D:\ErpOnecAgent\users
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory)][string]$Package,
    [Parameter(Mandatory)][string]$SiteConfig,
    [Parameter(Mandatory)][string]$CredentialDirectory,
    [string]$InstallDirectory = "$env:ProgramFiles\ErpOnecAgent",
    [string]$ServiceName = 'ErpOnecAgent',
    [string]$ReadUserFile = 'ERPIntegration_ODataRead.credential.clixml',
    [string]$CommandUserFile = 'ERPIntegration_Command.credential.clixml',
    [int]$SessionTimeoutSeconds = 240
)
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

function Step([string]$text) { Write-Host ("[{0:HH:mm:ss}] {1}" -f (Get-Date), $text) }

# .NET directly rather than Get-FileHash, which a damaged PSModulePath can hide.
function Get-Sha256([string]$path) {
    $sha = [Security.Cryptography.SHA256]::Create()
    $stream = [IO.File]::OpenRead($path)
    try { return -join ($sha.ComputeHash($stream) | ForEach-Object { $_.ToString('x2') }) } finally { $stream.Dispose(); $sha.Dispose() }
}

# Runs an agent CLI command; returns its exit code and last output line (the answer).
function Invoke-Agent([string]$exe, [string[]]$arguments) {
    Push-Location (Split-Path -Parent $exe)
    # Windows PowerShell turns a native command's stderr into errors, which 'Stop' would throw.
    $ErrorActionPreference = 'Continue'
    try {
        $lines = @(& $exe @arguments 2>&1 | ForEach-Object { "$_" } | Where-Object { $_.Trim() })
        return [pscustomobject]@{ Code = $LASTEXITCODE; Output = $(if ($lines.Count) { $lines[-1].Trim() } else { '' }) }
    } finally { Pop-Location }
}

$principal = [Security.Principal.WindowsPrincipal]::new([Security.Principal.WindowsIdentity]::GetCurrent())
if (-not $principal.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)) { throw 'Run this script from an elevated PowerShell session.' }
$packagePath = (Resolve-Path -LiteralPath $Package).Path
$sitePath = (Resolve-Path -LiteralPath $SiteConfig).Path
$credentials = (Resolve-Path -LiteralPath $CredentialDirectory).Path
$users = @(
    @{ Purpose = 'read'; File = (Join-Path $credentials $ReadUserFile) },
    @{ Purpose = 'command'; File = (Join-Path $credentials $CommandUserFile) })
foreach ($user in $users) { if (-not (Test-Path -LiteralPath $user.File -PathType Leaf)) { throw "Credential file not found: $($user.File)" } }
if (Get-Service -Name $ServiceName -ErrorAction SilentlyContinue | Where-Object Status -eq 'Running') {
    throw "Service $ServiceName is already running here. Use update-agent.ps1 to update an installed agent."
}

$site = Get-Content -LiteralPath $sitePath -Raw | ConvertFrom-Json
$dataDirectory = [string]$site.Agent.DataDirectory
if (-not $dataDirectory) { throw 'Agent:DataDirectory is not set in the site file.' }
Step "Site: AgentId=$($site.Agent.AgentId) SiteId=$($site.Agent.SiteId) ERP=$($site.Erp.BaseUrl)"

Step "Unpacking $packagePath"
$work = Join-Path ([IO.Path]::GetTempPath()) ('ErpOnecAgent-install-' + [Guid]::NewGuid().ToString('N'))
Add-Type -AssemblyName System.IO.Compression.FileSystem
[IO.Compression.ZipFile]::ExtractToDirectory($packagePath, $work)
try {
    Step 'Checking SHA256SUMS.txt'
    $sums = Join-Path $work 'SHA256SUMS.txt'
    if (-not (Test-Path -LiteralPath $sums)) { throw 'The package has no SHA256SUMS.txt.' }
    $checked = 0
    # The sums are over the release directory (app\), as update-agent.ps1 reads them.
    foreach ($line in Get-Content -LiteralPath $sums) {
        if (-not $line.Trim()) { continue }
        $hash, $relative = $line -split '  ', 2
        $file = Join-Path (Join-Path $work 'app') ($relative -replace '/', '\')
        if (-not (Test-Path -LiteralPath $file -PathType Leaf)) { throw "Package file missing: $relative" }
        if ((Get-Sha256 $file) -ne $hash.ToLowerInvariant()) { throw "Package file damaged: $relative" }
        $checked++
    }
    if ($checked -eq 0) { throw 'SHA256SUMS.txt lists no files.' }

    # The passwords are stored BEFORE the release is installed: install-agent.ps1 validates the
    # configuration, and a configuration without the two 1C credentials is not valid (first production
    # install, 2026-10-05). The agent from the unpacked package does it, reading this site file.
    New-Item -ItemType Directory -Force -Path (Join-Path $dataDirectory 'secrets') | Out-Null
    $packagedExe = Join-Path $work 'app\ErpOnecAgent.exe'
    foreach ($user in $users) {
        $credential = Import-Clixml -LiteralPath $user.File
        Step "Storing the $($user.Purpose) password of $($credential.UserName)"
        Push-Location (Split-Path -Parent $packagedExe)
        try {
            # The password goes through the pipe only: never on a command line, never printed.
            $credential.GetNetworkCredential().Password | & $packagedExe "--SiteConfigPath=$sitePath" --store-onec-credential --purpose $user.Purpose --username $credential.UserName | Out-Null
            if ($LASTEXITCODE -ne 0) { throw "Storing the $($user.Purpose) password failed." }
        } finally { Pop-Location }
    }

    Step 'Installing the release and the service (not started yet)'
    & (Join-Path $work 'scripts\install-agent.ps1') -PublishDirectory (Join-Path $work 'app') -ConfigPath $sitePath `
        -InstallDirectory $InstallDirectory -DataDirectory $dataDirectory -ServiceName $ServiceName -SkipCredentialPrompt -SkipStart | Out-Host
} finally {
    Remove-Item -LiteralPath $work -Recurse -Force -ErrorAction SilentlyContinue
}

$exe = Join-Path $InstallDirectory 'ErpOnecAgent.exe'
# The secrets were written before install-agent.ps1 set the ACL of the data directory; make sure the service can read them.
& icacls.exe (Join-Path $dataDirectory 'secrets') /grant "NT SERVICE\${ServiceName}:(OI)(CI)M" | Out-Null

foreach ($check in @(
    @{ Name = 'configuration'; Argument = '--validate-config' },
    @{ Name = '1C (health of the HTTP service)'; Argument = '--test-onec' },
    @{ Name = 'ERP (mTLS session)'; Argument = '--test-erp' })) {
    Step "Checking $($check.Name)"
    $result = Invoke-Agent $exe @($check.Argument)
    # The first request to a 1C base that is not running yet starts it and can take more than a
    # minute, longer than the agent's health timeout: give 1C a few more tries before giving up.
    for ($try = 1; $result.Code -ne 0 -and $check.Argument -eq '--test-onec' -and $try -le 10; $try++) {
        Step "  1C has not answered yet, trying again ($try of 10)"
        Start-Sleep -Seconds 30
        $result = Invoke-Agent $exe @($check.Argument)
    }
    if ($result.Code -ne 0) { throw "Check failed: $($check.Name) - $($result.Output). The service is installed but NOT started. Fix the cause and run this script again." }
    Step "  $($result.Output)"
}

Step 'Starting the service'
$since = Get-Date
Start-Service -Name $ServiceName
(Get-Service -Name $ServiceName).WaitForStatus('Running', [TimeSpan]::FromSeconds(60))
$logs = Join-Path $dataDirectory 'logs'
$deadline = $since.AddSeconds($SessionTimeoutSeconds)
$session = $false
while (-not $session -and (Get-Date) -lt $deadline) {
    Start-Sleep -Seconds 3
    if ((Get-Service -Name $ServiceName).Status -ne 'Running') { throw "The service stopped after the start. See the log in $logs." }
    $log = Get-ChildItem -LiteralPath $logs -Filter 'agent-*.json' -ErrorAction SilentlyContinue | Sort-Object LastWriteTime | Select-Object -Last 1
    if (-not $log) { continue }
    $stream = [IO.File]::Open($log.FullName, 'Open', 'Read', 'ReadWrite')
    try { $text = [IO.StreamReader]::new($stream, [Text.Encoding]::UTF8).ReadToEnd() } finally { $stream.Dispose() }
    $session = $text.IndexOf('ERP_SESSION_STARTED', [StringComparison]::Ordinal) -ge 0
}
if (-not $session) { throw "No ERP session (ERP_SESSION_STARTED) within $SessionTimeoutSeconds s. The service is running; see the log in $logs." }
$version = (Invoke-Agent $exe @('--version')).Output
Step "Installed $version. The service is running and the ERP session is open. Logs: $logs"
