[CmdletBinding()]
param([string]$SigningCertificateThumbprint, [string]$Version)
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest
$root = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '..\..')).Path
$localSdk = Join-Path $root '.dotnet\dotnet.exe'
$dotnet = if (Test-Path -LiteralPath $localSdk) { $localSdk } else { (Get-Command dotnet -ErrorAction Stop).Source }
$artifacts = Join-Path $root 'artifacts'
# The release version: -Version, else the latest vX.Y.Z tag on HEAD's history. It is what
# --version prints, what ERP compares with its minimum, and what update-agent.ps1 compares.
if (-not $Version) {
    $tag = (& git -C $root describe --tags --match 'v[0-9]*' --abbrev=0 2>$null)
    if ($LASTEXITCODE -ne 0 -or -not $tag) { throw 'No -Version and no vX.Y.Z tag: tag the release commit (git tag v1.1.0) or pass -Version.' }
    $Version = $tag.TrimStart('v')
}
if ($Version -notmatch '^\d+\.\d+\.\d+$') { throw "Version '$Version' is not X.Y.Z." }
$commit = (& git -C $root rev-parse --short HEAD).Trim()
$dirty = [bool](& git -C $root status --porcelain)
if ($dirty) { Write-Warning 'The working tree has uncommitted changes: the release does not match any commit.' }
$publish = Join-Path $artifacts 'publish\win-x64'
$expectedPublish = [IO.Path]::GetFullPath((Join-Path $root 'artifacts\publish\win-x64'))
if ([IO.Path]::GetFullPath($publish) -ne $expectedPublish) { throw 'Unsafe publish directory.' }
if (Test-Path -LiteralPath $publish) { Remove-Item -LiteralPath $publish -Recurse -Force }
& $dotnet restore (Join-Path $root 'ErpOnecAgent.sln') --locked-mode
if ($LASTEXITCODE -ne 0) { throw 'Restore failed.' }
& $dotnet test (Join-Path $root 'ErpOnecAgent.sln') -c Release --no-restore
if ($LASTEXITCODE -ne 0) { throw 'Tests failed.' }
& $dotnet publish (Join-Path $root 'src\ErpOnecAgent.Service\ErpOnecAgent.Service.csproj') -c Release -r win-x64 --self-contained true --no-restore -o $publish -p:Version=$Version -p:SourceRevisionId=$commit
if ($LASTEXITCODE -ne 0) { throw 'Publish failed.' }
& (Join-Path $PSScriptRoot 'new-sbom.ps1') -RepositoryRoot $root -OutputPath (Join-Path $artifacts 'sbom.cdx.json') -Version $Version
if ($SigningCertificateThumbprint) {
    $signtool = (Get-Command signtool.exe -ErrorAction Stop).Source
    Get-ChildItem -LiteralPath $publish -File | Where-Object Extension -in '.exe','.dll' | ForEach-Object { & $signtool sign /sha1 $SigningCertificateThumbprint /fd SHA256 /td SHA256 /tr 'http://timestamp.digicert.com' $_.FullName; if ($LASTEXITCODE -ne 0) { throw "Signing failed: $($_.Name)" } }
} else { Write-Warning 'Artifacts are unsigned and are not a production release. Supply -SigningCertificateThumbprint in the owner-controlled build environment.' }
& (Join-Path $PSScriptRoot 'new-manifest.ps1') -InputDirectory $publish -OutputPath (Join-Path $artifacts 'SHA256SUMS.txt')

# The update package: app\ (the release), SHA256SUMS.txt over app\, and the operator scripts.
# update-agent.ps1 -Package <zip> installs it over a running site and rolls back on failure.
$packageRoot = Join-Path $artifacts "package\ErpOnecAgent-$Version-win-x64"
if (Test-Path -LiteralPath $packageRoot) { Remove-Item -LiteralPath $packageRoot -Recurse -Force }
New-Item -ItemType Directory -Force -Path "$packageRoot\scripts" | Out-Null
Copy-Item -LiteralPath $publish -Destination (Join-Path $packageRoot 'app') -Recurse
Copy-Item -LiteralPath (Join-Path $artifacts 'SHA256SUMS.txt') -Destination $packageRoot
foreach ($script in 'update-agent.ps1','set-quiet-window.ps1','install-site.ps1','install-agent.ps1','repair-agent.ps1','repair-database.ps1','uninstall-agent.ps1','set-onec-credentials.ps1','collect-diagnostics.ps1') {
    Copy-Item -LiteralPath (Join-Path $PSScriptRoot $script) -Destination "$packageRoot\scripts"
}
$zip = Join-Path $artifacts "ErpOnecAgent-$Version-win-x64.zip"
if (Test-Path -LiteralPath $zip) { Remove-Item -LiteralPath $zip -Force }
Add-Type -AssemblyName System.IO.Compression.FileSystem
[IO.Compression.ZipFile]::CreateFromDirectory($packageRoot, $zip)
Write-Host "Release $Version ($commit): $zip"
