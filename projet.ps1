param(
    [ValidateSet('setup', 'test', 'batch', 'mongo', 'generate', 'stream', 'stop')]
    [string]$Commande = 'batch',
    [string]$DataDir,
    [string]$Month,
    [int]$Seconds = 120,
    [int]$Rate = 10
)

$ErrorActionPreference = 'Stop'
Push-Location $PSScriptRoot
try {
    if ($DataDir) {
        if (-not (Test-Path -LiteralPath (Join-Path $DataDir 'catalogue_produits.csv'))) {
            throw 'DataDir doit contenir catalogue_produits.csv.'
        }
        $env:DATA_DIR = (Resolve-Path -LiteralPath $DataDir).Path.Replace('\', '/')
    }
    docker info --format '{{.ServerVersion}}' | Out-Null
    if ($LASTEXITCODE -ne 0) { throw 'Lance Docker Desktop, puis reessaie.' }
    switch ($Commande) {
        'setup' {
            docker compose --profile tools pull
            if ($LASTEXITCODE -ne 0) { throw 'Telechargement des images impossible.' }
            docker compose up -d --wait mongo kafka
        }
        'stop' { docker compose stop }
        'test' { docker compose run --rm app test }
        default {
            if ($Commande -eq 'mongo') { docker compose up -d --wait mongo }
            if ($Commande -in @('generate', 'stream')) { docker compose up -d --wait mongo kafka }
            if ($LASTEXITCODE -ne 0) { throw 'Un service ne démarre pas.' }
            $appArgs = @($Commande)
            if ($Month) {
                if ($Month -notmatch '^\d{4}-(0[1-9]|1[0-2])$') { throw 'Month attendu : AAAA-MM.' }
                $appArgs += @('--month', $Month)
            }
            if ($Commande -in @('generate', 'stream')) { $appArgs += @('--seconds', "$Seconds") }
            if ($Commande -eq 'generate') { $appArgs += @('--rate', "$Rate") }
            docker compose run --rm app @appArgs
        }
    }
    if ($LASTEXITCODE -ne 0) { throw "La commande a echoue (code $LASTEXITCODE)." }
}
finally { Pop-Location }
