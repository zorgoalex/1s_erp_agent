<#
Repairs the agent's own SQLite database when the service does not start with
"SQLite integrity check failed: ... missing from index ..." (an index out of step with its table,
e.g. after a hard power loss or a Windows stop error). Run in an ELEVATED PowerShell:

    powershell -ExecutionPolicy Bypass -File repair-database.ps1

1. stops the service (if running) and keeps a copy of agent.db (+ -wal/-shm) in data\corrupt-<time>\;
2. rebuilds every index (REINDEX) with the SQLite library shipped with the agent;
3. runs PRAGMA integrity_check; only on "ok" it starts the service again.
Table rows are not changed. If the check is still not "ok", nothing is started and the copy is kept:
then restore the newest good backup from data\backups (docs/operations.md, "Восстановление").
#>
[CmdletBinding()]
param(
    [string]$DataDirectory = "$env:ProgramData\ErpOnecAgent",
    [string]$InstallDirectory = "$env:ProgramFiles\ErpOnecAgent",
    [string]$ServiceName = 'ErpOnecAgent',
    [switch]$NoServiceControl
)
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

$database = Join-Path $DataDirectory 'data\agent.db'
if (-not (Test-Path -LiteralPath $database)) { throw "No database at $database" }
$library = Get-ChildItem -LiteralPath $InstallDirectory -Recurse -Filter 'e_sqlite3.dll' | Select-Object -First 1
if (-not $library) { throw "e_sqlite3.dll not found under $InstallDirectory" }

if (-not $NoServiceControl) {
    $service = Get-Service -Name $ServiceName
    if ($service.Status -ne 'Stopped') {
        Stop-Service -Name $ServiceName -Force
        $service.WaitForStatus('Stopped', [TimeSpan]::FromSeconds(60))
    }
}

$copy = Join-Path $DataDirectory ('data\corrupt-' + (Get-Date -Format 'yyyyMMdd-HHmmss'))
New-Item -ItemType Directory -Force -Path $copy | Out-Null
Get-ChildItem -LiteralPath (Join-Path $DataDirectory 'data') -File -Filter 'agent.db*' | Copy-Item -Destination $copy -Force
Write-Host "Copy of the damaged database: $copy"

$source = @'
using System;
using System.Collections.Generic;
using System.Runtime.InteropServices;
using System.Text;
public static class AgentDbRepair {
    [DllImport("kernel32", CharSet = CharSet.Unicode, SetLastError = true)] static extern IntPtr LoadLibrary(string path);
    [DllImport("e_sqlite3", CallingConvention = CallingConvention.Cdecl)] static extern int sqlite3_open_v2(byte[] name, out IntPtr db, int flags, IntPtr vfs);
    [DllImport("e_sqlite3", CallingConvention = CallingConvention.Cdecl)] static extern int sqlite3_close_v2(IntPtr db);
    [DllImport("e_sqlite3", CallingConvention = CallingConvention.Cdecl)] static extern int sqlite3_busy_timeout(IntPtr db, int ms);
    [DllImport("e_sqlite3", CallingConvention = CallingConvention.Cdecl)] static extern int sqlite3_prepare_v2(IntPtr db, byte[] sql, int bytes, out IntPtr stmt, IntPtr tail);
    [DllImport("e_sqlite3", CallingConvention = CallingConvention.Cdecl)] static extern int sqlite3_step(IntPtr stmt);
    [DllImport("e_sqlite3", CallingConvention = CallingConvention.Cdecl)] static extern IntPtr sqlite3_column_text(IntPtr stmt, int column);
    [DllImport("e_sqlite3", CallingConvention = CallingConvention.Cdecl)] static extern int sqlite3_finalize(IntPtr stmt);
    [DllImport("e_sqlite3", CallingConvention = CallingConvention.Cdecl)] static extern IntPtr sqlite3_errmsg(IntPtr db);
    static byte[] Utf8(string s) { return Encoding.UTF8.GetBytes(s + "\0"); }
    static string Text(IntPtr p) {
        if (p == IntPtr.Zero) return null;
        var bytes = new List<byte>();
        for (var i = 0; ; i++) { var b = Marshal.ReadByte(p, i); if (b == 0) break; bytes.Add(b); }
        return Encoding.UTF8.GetString(bytes.ToArray());
    }
    public static void Load(string path) { if (LoadLibrary(path) == IntPtr.Zero) throw new InvalidOperationException("Cannot load " + path); }
    // Runs one statement and returns the first column of every row.
    static List<string> Query(IntPtr db, string sql) {
        IntPtr stmt;
        if (sqlite3_prepare_v2(db, Utf8(sql), -1, out stmt, IntPtr.Zero) != 0) throw new InvalidOperationException(sql + ": " + Text(sqlite3_errmsg(db)));
        var rows = new List<string>();
        try {
            while (true) {
                var rc = sqlite3_step(stmt);
                if (rc == 100) { rows.Add(Text(sqlite3_column_text(stmt, 0))); continue; }
                if (rc == 101) break;
                throw new InvalidOperationException(sql + ": " + Text(sqlite3_errmsg(db)));
            }
        } finally { sqlite3_finalize(stmt); }
        return rows;
    }
    public static string[] Repair(string path) {
        IntPtr db;
        if (sqlite3_open_v2(Utf8(path), out db, 2 /* READWRITE */, IntPtr.Zero) != 0) throw new InvalidOperationException("Cannot open " + path);
        try {
            sqlite3_busy_timeout(db, 30000);
            Query(db, "REINDEX;");
            Query(db, "PRAGMA wal_checkpoint(TRUNCATE);");
            return Query(db, "PRAGMA integrity_check;").ToArray();
        } finally { sqlite3_close_v2(db); }
    }
}
'@
Add-Type -TypeDefinition $source
[AgentDbRepair]::Load($library.FullName)
$result = [AgentDbRepair]::Repair($database)
if ($result.Count -eq 1 -and $result[0] -eq 'ok') {
    Write-Host 'Indexes rebuilt; integrity check: ok'
    if (-not $NoServiceControl) {
        Start-Service -Name $ServiceName
        (Get-Service -Name $ServiceName).WaitForStatus('Running', [TimeSpan]::FromSeconds(60))
        Write-Host "Service $ServiceName started"
    }
}
else {
    Write-Warning ('Integrity check is still not ok: ' + (($result | Select-Object -First 5) -join ' | '))
    Write-Warning "The service was NOT started. The damaged copy is kept in $copy"
    exit 2
}
