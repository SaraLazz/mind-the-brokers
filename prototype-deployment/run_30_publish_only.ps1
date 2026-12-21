# Save this file beside run_experiment.py. Requires Docker Desktop (Linux containers).
[CmdletBinding()]
param(
    [ValidateRange(1, 10000)]
    [int]$Replicas = 30,

    [ValidateSet('full', 'known-topics')]
    [string]$DiscoveryMode = 'full',

    [string]$BrokersFile = $env:OVERLAY_BROKERS_FILE
)

# Windows PowerShell can represent native stderr progress as ErrorRecord objects.
# Check native exit codes explicitly; keep filesystem errors terminating.
$ErrorActionPreference = 'Continue'
$composeFile = Join-Path $PSScriptRoot 'overlay_experiment\compose.yaml'
if ([string]::IsNullOrWhiteSpace($BrokersFile)) {
    throw 'Indica la lista dei broker con -BrokersFile oppure OVERLAY_BROKERS_FILE.'
}
$brokersFile = (Resolve-Path -LiteralPath $BrokersFile -ErrorAction Stop).Path
foreach ($requiredFile in @($composeFile, $brokersFile)) {
    if (-not (Test-Path -LiteralPath $requiredFile -PathType Leaf)) {
        throw "File mancante: $requiredFile. Salva lo script nella cartella del progetto aggiornato."
    }
}
Get-Command docker -ErrorAction Stop | Out-Null

$stamp = Get-Date -Format 'yyyyMMdd-HHmmss'
$suffix = [guid]::NewGuid().ToString('N').Substring(0, 8)
$campaign = Join-Path $PSScriptRoot "overlay_experiment\results\campaign-$Replicas-$stamp-$suffix"
New-Item -ItemType Directory -Path $campaign -Force -ErrorAction Stop | Out-Null
$summaryFile = Join-Path $campaign 'replicas.csv'
$previousBrokersFile = $env:OVERLAY_BROKERS_FILE
$previousResultsDir = $env:OVERLAY_RESULTS_DIR

try {
    $env:OVERLAY_BROKERS_FILE = (Resolve-Path -LiteralPath $brokersFile -ErrorAction Stop).Path
    $env:OVERLAY_RESULTS_DIR = (Resolve-Path -LiteralPath $campaign -ErrorAction Stop).Path
    Write-Host "Risultati della campagna: $campaign"

    docker compose -f $composeFile build
    if ($LASTEXITCODE -ne 0) {
        throw 'Build fallita: campagna non avviata.'
    }

    $dockerArguments = @(
        'compose', '-f', $composeFile, 'run', '--rm', '-T', 'mqtt-overlay',
        '--traffic-mode', 'publish-only', '--discovery-mode', $DiscoveryMode,
        '--clients', '100', '--broker-limit', '10',
        '--relay-probability', '0.5', '--relay-broker-fraction', '0.5',
        '--topic-count', '500', '--relay-workers', '0',
        '--welcome-interval', '10', '--publisher-timeout', '120',
        '--stable-seconds', '60', '--timeout', '3600'
    )

    for ($replica = 1; $replica -le $Replicas; $replica++) {
        Write-Host "========== REPLICA $replica / $Replicas =========="
        $log = Join-Path $campaign ('replica-{0:D2}.log' -f $replica)
        $before = @(Get-ChildItem -LiteralPath $campaign -Directory -ErrorAction Stop |
            Select-Object -ExpandProperty Name)
        $startedAt = [DateTime]::UtcNow.ToString('o')

        # Convert native progress to text before Tee-Object to avoid misleading
        # red NativeCommandError formatting in Windows PowerShell 5.1.
        & docker @dockerArguments 2>&1 |
            ForEach-Object { $_.ToString() } |
            Tee-Object -FilePath $log -ErrorAction Stop
        $runExitCode = $LASTEXITCODE

        $newDirectories = @(Get-ChildItem -LiteralPath $campaign -Directory -ErrorAction Stop |
            Where-Object { $_.Name -notin $before })
        $report = $null
        if ($newDirectories.Count -eq 1) {
            $reportFile = Join-Path $newDirectories[0].FullName 'report.json'
            if (Test-Path -LiteralPath $reportFile -PathType Leaf) {
                $report = Get-Content -LiteralPath $reportFile -Raw -ErrorAction Stop |
                    ConvertFrom-Json -ErrorAction Stop
            }
        }
        $outcome = if ($null -ne $report) { $report.outcome } else { 'missing_report' }
        $runDirectory = if ($newDirectories.Count -eq 1) { $newDirectories[0].Name } else { '' }
        [pscustomobject]@{
            replica = $replica
            run_directory = $runDirectory
            outcome = $outcome
            exit_code = $runExitCode
            started_at_utc = $startedAt
            finished_at_utc = [DateTime]::UtcNow.ToString('o')
        } | Export-Csv -LiteralPath $summaryFile -Append -NoTypeInformation -Encoding UTF8 -ErrorAction Stop
        Write-Host "Replica $replica terminata: $outcome (codice $runExitCode)."

        if ($runExitCode -notin @(0, 2) -or $null -eq $report) {
            throw "Errore nella replica $replica. Controlla $log. Campagna interrotta."
        }
        if ($report.traffic_mode -ne 'publish-only' -or $report.discovery_mode -ne $DiscoveryMode) {
            throw "Configurazione inattesa nella replica $replica. Controlla il report."
        }
        if (($runExitCode -eq 0 -and $outcome -ne 'converged') -or
            ($runExitCode -eq 2 -and $outcome -notin @('timeout', 'no_usable_brokers'))) {
            throw "Replica $replica interrotta o con errore ($outcome). Campagna fermata; risultati conservati."
        }
    }
    Write-Host "Campagna terminata. Risultati: $campaign"
}
finally {
    $env:OVERLAY_BROKERS_FILE = $previousBrokersFile
    $env:OVERLAY_RESULTS_DIR = $previousResultsDir
}
