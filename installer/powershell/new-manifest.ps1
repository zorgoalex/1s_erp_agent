[CmdletBinding()]
param([Parameter(Mandatory)][string]$InputDirectory,[Parameter(Mandatory)][string]$OutputPath)
# Windows PowerShell 5.1 compatible, no module cmdlets (Get-FileHash lives in a module that a
# damaged PSModulePath hides): hashes come from .NET directly.
$root = (Resolve-Path -LiteralPath $InputDirectory).Path.TrimEnd('\')
$sha = [Security.Cryptography.SHA256]::Create()
try {
    $lines = Get-ChildItem -LiteralPath $root -File -Recurse | Sort-Object FullName | ForEach-Object {
        $relative = $_.FullName.Substring($root.Length + 1).Replace('\','/')
        $stream = [IO.File]::OpenRead($_.FullName)
        try { $hash = -join ($sha.ComputeHash($stream) | ForEach-Object { $_.ToString('x2') }) } finally { $stream.Dispose() }
        '{0}  {1}' -f $hash,$relative
    }
} finally { $sha.Dispose() }
[IO.File]::WriteAllLines([IO.Path]::GetFullPath($OutputPath),[string[]]$lines,[Text.UTF8Encoding]::new($false))
