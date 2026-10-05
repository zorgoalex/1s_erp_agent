<#
.SYNOPSIS
Creates two scheduled tasks around the nightly forced reboot of this computer, so the 1C file base is closed cleanly.

.DESCRIPTION
The computer is rebooted every night by a scheduler task that kills programs. The published 1C file base is kept open
by the web server, and the agent talks to it. This script adds:

  1. "ErpOnec - stop before reboot"  at -StopAt  (default 04:50): stops the agent service, then the web server service,
     in that order, and waits for each to stop. Nothing else is touched.
  2. "ErpOnec - start after reboot"  at -StartAt (default 05:20): starts the web server and the agent if they are not
     running. After a normal reboot both start by themselves and this task does nothing; it exists for the night when
     the reboot does not happen, so the services are not left stopped until morning.

Both tasks run as SYSTEM. Run this script once from an elevated PowerShell. Safe to run again (the tasks are replaced).
To remove:  schtasks /Delete /TN "ErpOnec - stop before reboot" /F   and the same for "ErpOnec - start after reboot".

.EXAMPLE
powershell -ExecutionPolicy Bypass -File setup-stop-before-reboot.ps1
#>
[CmdletBinding()]
param(
    [string]$StopAt = '04:50',
    [string]$StartAt = '05:20',
    [string]$AgentService = 'ErpOnecAgent',
    [string]$WebServerService = 'Apache2.4',
    # Only write the two task scripts into this folder and stop: no tasks are created, no admin rights needed.
    [string]$RenderOnlyTo
)
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

foreach ($time in $StopAt, $StartAt) { if ($time -notmatch '^([01]\d|2[0-3]):[0-5]\d$') { throw "Time must be HH:mm, got '$time'." } }
foreach ($name in $AgentService, $WebServerService) { if ($name -notmatch '^[A-Za-z0-9._ -]+$') { throw "Unexpected service name '$name'." } }

# One script for both tasks. __ORDER__ is the list of services in the order they are handled.
$template = @'
param([Parameter(Mandatory)][ValidateSet('stop', 'start')][string]$Action)
$ErrorActionPreference = 'Continue'
$log = '__LOG__'
function Log([string]$text) { Add-Content -LiteralPath $log -Value ("{0:yyyy-MM-dd HH:mm:ss} {1,-5} {2}" -f (Get-Date), $Action, $text) }
# Stop: the agent first (it makes no request while the web server goes down), then the web server.
# Start: the web server first (the agent needs 1C), then the agent.
$services = if ($Action -eq 'stop') { '__AGENT__', '__WEB__' } else { '__WEB__', '__AGENT__' }
foreach ($name in $services) {
    try {
        $service = Get-Service -Name $name
        if ($Action -eq 'stop') {
            if ($service.Status -ne 'Stopped') { Stop-Service -Name $name -Force; $service.WaitForStatus('Stopped', [TimeSpan]::FromSeconds(120)) }
            Log ($name + ': ' + (Get-Service -Name $name).Status)
        } elseif ($service.Status -ne 'Running') {
            Start-Service -Name $name; $service.WaitForStatus('Running', [TimeSpan]::FromSeconds(120))
            Log ($name + ': started by the task')
        } else { Log ($name + ': already running') }
    } catch { Log ($name + ': FAILED ' + $_.Exception.Message) }
}
'@

$directory = if ($RenderOnlyTo) { $RenderOnlyTo } else { Join-Path $env:ProgramData 'ErpOnecAgent\reboot' }
if (-not $RenderOnlyTo) {
    $principal = [Security.Principal.WindowsPrincipal]::new([Security.Principal.WindowsIdentity]::GetCurrent())
    if (-not $principal.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)) { throw 'Run this script from an elevated PowerShell session.' }
    foreach ($name in $AgentService, $WebServerService) {
        if (-not (Get-Service -Name $name -ErrorAction SilentlyContinue)) { throw "Service '$name' was not found on this computer. Pass the right name with -AgentService / -WebServerService." }
    }
}
New-Item -ItemType Directory -Force -Path $directory | Out-Null
$log = Join-Path $directory 'reboot-tasks.log'
$script = Join-Path $directory 'reboot-services.ps1'
Set-Content -LiteralPath $script -Encoding ascii -Value $template.Replace('__LOG__', $log).Replace('__AGENT__', $AgentService).Replace('__WEB__', $WebServerService)
if ($RenderOnlyTo) { Write-Host "Rendered $script (no tasks created)."; return }

$tasks = @(
    @{ Name = 'ErpOnec - stop before reboot'; Time = $StopAt; Action = 'stop' },
    @{ Name = 'ErpOnec - start after reboot'; Time = $StartAt; Action = 'start' })
foreach ($task in $tasks) {
    # No quotes inside the command: Windows PowerShell passes embedded quotes to schtasks unreliably,
    # and the script path (under ProgramData) has no spaces.
    if ($script -match '\s') { throw "The task script path must not contain spaces: $script" }
    $command = "powershell.exe -NoProfile -ExecutionPolicy Bypass -File $script -Action $($task.Action)"
    & schtasks.exe /Create /TN $task.Name /SC DAILY /ST $task.Time /RU SYSTEM /RL HIGHEST /F /TR $command | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "Creating the task '$($task.Name)' failed." }
    Write-Host ("Task '{0}' created: every day at {1}" -f $task.Name, $task.Time)
}
Write-Host "Services: agent '$AgentService', web server '$WebServerService'. Log: $log"
Write-Host 'Nothing was stopped now. The first run is at the next scheduled time.'
