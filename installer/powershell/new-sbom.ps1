[CmdletBinding()]
param([Parameter(Mandatory)][string]$RepositoryRoot,[Parameter(Mandatory)][string]$OutputPath,[string]$Version = '1.0.0')
# Windows PowerShell 5.1 compatible (no ConvertFrom-Json -AsHashtable): the release is built there too.
$components = @{}
Get-ChildItem -LiteralPath $RepositoryRoot -Filter 'packages.lock.json' -Recurse | ForEach-Object {
    $lock = Get-Content -LiteralPath $_.FullName -Raw | ConvertFrom-Json
    foreach ($framework in $lock.dependencies.PSObject.Properties) {
        foreach ($entry in $framework.Value.PSObject.Properties) {
            if ($entry.Value.type -eq 'Project') { continue }
            $resolved = [string]$entry.Value.resolved
            $key = "$($entry.Name)/$resolved"
            $components[$key] = [ordered]@{ type='library'; name=$entry.Name; version=$resolved; purl="pkg:nuget/$([Uri]::EscapeDataString($entry.Name))@$resolved" }
        }
    }
}
$sbom = [ordered]@{
    bomFormat='CycloneDX'; specVersion='1.6'; serialNumber="urn:uuid:$([guid]::NewGuid())"; version=1
    metadata=[ordered]@{ timestamp=[DateTimeOffset]::UtcNow.ToString('O'); component=[ordered]@{ type='application'; name='ErpOnecAgent'; version=$Version } }
    components=@($components.Values | Sort-Object { $_.name },{ $_.version })
}
$json = $sbom | ConvertTo-Json -Depth 10
[IO.File]::WriteAllText([IO.Path]::GetFullPath($OutputPath),$json,[Text.UTF8Encoding]::new($false))
