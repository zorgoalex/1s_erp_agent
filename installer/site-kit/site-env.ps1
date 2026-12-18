# Dot-sourced by the numbered steps. Creates appsettings.site.json from the template on the first run and puts
# addresses that must not live in the repository (ERP_BASE_URL) into it: from the environment variable, else from
# .env in this folder (KEY=VALUE lines). The site file keeps the value, so later runs need neither.
function Initialize-SiteFile([string]$Site) {
    if (-not (Test-Path -LiteralPath $Site)) { Copy-Item -LiteralPath (Join-Path $PSScriptRoot 'appsettings.site.production.json') -Destination $Site }
    $json = Get-Content -LiteralPath $Site -Raw
    if ($json -notmatch '\$\{ERP_BASE_URL\}') { return }
    $value = $env:ERP_BASE_URL
    $envFile = Join-Path $PSScriptRoot '.env'
    if (-not $value -and (Test-Path -LiteralPath $envFile)) {
        foreach ($line in Get-Content -LiteralPath $envFile) {
            if ($line -match '^\s*ERP_BASE_URL\s*=\s*(.+?)\s*$') { $value = $Matches[1].Trim('"', "'") }
        }
    }
    if (-not $value) { throw "Set ERP_BASE_URL (environment variable or .env next to this script) to the ERP address for the agent." }
    if ($value -notmatch '^https://[^\s"]+$') { throw 'ERP_BASE_URL must be an https:// address.' }
    Set-Content -LiteralPath $Site -Value $json.Replace('${ERP_BASE_URL}', $value) -Encoding UTF8 -NoNewline
}
