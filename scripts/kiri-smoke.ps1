param(
    [string]$CandidateBinary = (Join-Path $PSScriptRoot '..\target\release\nats-rs'),
    [string]$ReportPath = '',
    [switch]$RemoveImages,
    [switch]$StopEngineIfStarted
)

$ErrorActionPreference = 'Continue'
Set-StrictMode -Version 2.0

function Write-Step([string]$Message) { Write-Host "[kiri-smoke] $Message" }

function Invoke-Kiri {
    param([string[]]$Arguments, [switch]$AllowFailure)
    $output = & kiri @Arguments 2>&1 | ForEach-Object { "$_" }
    $code = $LASTEXITCODE
    if (-not $AllowFailure -and $code -ne 0) {
        throw "kiri $($Arguments -join ' ') failed ($code): $($output -join "`n")"
    }
    return @{ Code = $code; Output = @($output) }
}

function Get-FreeTcpPort {
    $listener = New-Object System.Net.Sockets.TcpListener([System.Net.IPAddress]::Loopback, 0)
    $listener.Start()
    try { return ([System.Net.IPEndPoint]$listener.LocalEndpoint).Port }
    finally { $listener.Stop() }
}

function Wait-TcpPort([int]$Port, [int]$TimeoutSeconds = 15) {
    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)
    while ((Get-Date) -lt $deadline) {
        $client = New-Object System.Net.Sockets.TcpClient
        try {
            $iar = $client.BeginConnect('127.0.0.1', $Port, $null, $null)
            if ($iar.AsyncWaitHandle.WaitOne(250) -and $client.Connected) {
                $client.EndConnect($iar)
                $client.Close()
                return
            }
        } catch { } finally { $client.Close() }
        Start-Sleep -Milliseconds 100
    }
    throw "port 127.0.0.1:$Port did not become ready"
}

function Remove-KiriContainer([string]$Name) {
    Invoke-Kiri @('rm', '-f', $Name) -AllowFailure | Out-Null
}

function Get-KiriLogs([string]$Name) {
    $result = Invoke-Kiri @('logs', $Name) -AllowFailure
    return ($result.Output -join "`n")
}

function Get-HttpJson([int]$Port, [string]$Path) {
    $response = Invoke-WebRequest -UseBasicParsing -Uri ("http://127.0.0.1:{0}{1}" -f $Port, $Path) -TimeoutSec 10
    if ([int]$response.StatusCode -ne 200) { throw "GET $Path returned $($response.StatusCode)" }
    $contentType = [string]$response.Headers['Content-Type']
    if (-not $contentType.StartsWith('application/json')) { throw "GET $Path wrong content type: $contentType" }
    return ($response.Content | ConvertFrom-Json)
}

function ConvertTo-CanonicalJson($Value) {
    if ($null -eq $Value) { return 'null' }
    if ($Value -is [string] -or $Value -is [char]) { return (ConvertTo-Json ([string]$Value) -Compress) }
    if ($Value -is [bool] -or $Value -is [ValueType]) { return (ConvertTo-Json $Value -Compress) }
    if ($Value -is [System.Collections.IDictionary]) {
        $parts = @()
        foreach ($key in @($Value.Keys | Sort-Object)) {
            $parts += (ConvertTo-Json ([string]$key) -Compress) + ':' + (ConvertTo-CanonicalJson $Value[$key])
        }
        return '{' + ($parts -join ',') + '}'
    }
    if ($Value -is [System.Collections.IEnumerable]) {
        $parts = @()
        foreach ($item in $Value) { $parts += (ConvertTo-CanonicalJson $item) }
        return '[' + ($parts -join ',') + ']'
    }
    $parts = @()
    foreach ($property in @($Value.PSObject.Properties | Sort-Object Name)) {
        $parts += (ConvertTo-Json ([string]$property.Name) -Compress) + ':' + (ConvertTo-CanonicalJson $property.Value)
    }
    return '{' + ($parts -join ',') + '}'
}

function Normalize-Jsz($Value) {
    $Value.server_id = '<server_id>'
    $Value.now = '<now>'
    $configNames = @($Value.config.PSObject.Properties | ForEach-Object { $_.Name })
    if ($configNames -contains 'store_dir') {
        # JS on: limits are host-dependent in the Go reference; the Rust
        # subset reports zero. This mirrors the WSL differential normalizer.
        $Value.config.max_memory = '<machine_max_memory>'
        $Value.config.max_storage = '<machine_max_storage>'
    }
    return $Value
}

function Normalize-AccountzG($Value) {
    $Value.server_id = '<server_id>'
    $Value.now = '<now>'
    $detail = $Value.account_detail
    $detail.update_time = '<update_time>'
    if (@($detail.PSObject.Properties | ForEach-Object { $_.Name }) -contains 'imports') {
        $detail.imports = @($detail.imports | Sort-Object @{ Expression = { $_.to } }, @{ Expression = { $_.subject } })
    }
    if (@($detail.PSObject.Properties | ForEach-Object { $_.Name }) -contains 'exports') {
        $detail.exports = @($detail.exports | Sort-Object subject)
    }
    return $Value
}

function Normalize-Subsz($Value) {
    $Value.server_id = '<server_id>'
    $Value.now = '<now>'
    return $Value
}

function Invoke-KiriNatsScenario([int]$ClientPort, [int]$MonitorPort) {
    $tcp = New-Object System.Net.Sockets.TcpClient
    $tcp.ReceiveTimeout = 6000
    $tcp.SendTimeout = 6000
    $tcp.Connect('127.0.0.1', $ClientPort)
    $stream = $tcp.GetStream()
    $reader = New-Object System.IO.StreamReader($stream, [System.Text.Encoding]::ASCII)
    $writer = New-Object System.IO.StreamWriter($stream, [System.Text.Encoding]::ASCII)
    $writer.NewLine = "`r`n"
    $writer.AutoFlush = $true
    try {
        $info = $reader.ReadLine()
        if ($info -notmatch '^INFO ') { throw "expected INFO, got $info" }
        $infoJson = $info.Substring(5) | ConvertFrom-Json
        if ($infoJson.version -ne '2.15.4') { throw "unexpected INFO.version $($infoJson.version)" }

        function Read-UntilPong([System.IO.StreamReader]$R) {
            $lines = @()
            while ($true) {
                $line = $R.ReadLine()
                if ($null -eq $line) { throw 'unexpected EOF before PONG' }
                $lines += $line
                if ($line -eq 'PONG') { return $lines }
            }
        }

        $writer.Write("CONNECT {`"verbose`":false,`"pedantic`":false,`"headers`":true}`r`nPING`r`n")
        $connectFrames = @(Read-UntilPong $reader)
        $writer.Write("SUB foo 1`r`nPING`r`n")
        $subscribeFrames = @(Read-UntilPong $reader)
        $writer.Write("PUB foo 5`r`nhello`r`nPING`r`n")
        $publishFrames = @(Read-UntilPong $reader)
        $transcript = @($connectFrames + $subscribeFrames + $publishFrames)

        $jsz = Normalize-Jsz (Get-HttpJson $MonitorPort '/jsz')
        $accountz = Normalize-AccountzG (Get-HttpJson $MonitorPort '/accountz?acc=$G')
        $subsz = Normalize-Subsz (Get-HttpJson $MonitorPort '/subsz?acc=$G')
        return @{
            Info = $infoJson
            Transcript = $transcript
            Jsz = $jsz
            AccountzG = $accountz
            SubszG = $subsz
        }
    }
    finally {
        $writer.Close(); $reader.Close(); $tcp.Close()
    }
}

$candidate = (Resolve-Path -LiteralPath $CandidateBinary).Path
if (-not (Test-Path -LiteralPath $candidate -PathType Leaf)) { throw "candidate binary missing: $candidate" }
Write-Step "candidate Linux binary: $candidate"

$engine = (Invoke-Kiri @('engine', 'status', '--json') -AllowFailure).Output -join "`n"
$engineJson = $engine | ConvertFrom-Json
$startedEngine = $false
if ($engineJson.state -ne 'running') {
    Write-Step 'starting Kiri engine'
    Invoke-Kiri @('engine', 'start') | Out-Null
    $startedEngine = $true
    Start-Sleep -Seconds 2
    $engineJson = ((Invoke-Kiri @('engine', 'status', '--json') -AllowFailure).Output -join "`n") | ConvertFrom-Json
}
if ($engineJson.state -ne 'running') { throw 'Kiri engine is not running' }
Write-Step "Kiri engine $($engineJson.version) API $($engineJson.api_version)"

# Pull only when missing; kiri pull is a cheap cache check for present images.
$images = (Invoke-Kiri @('images') -AllowFailure).Output -join "`n"
foreach ($image in @('nats:2.15.4', 'debian:bookworm-slim')) {
    if ($images -notmatch [regex]::Escape($image)) {
        $pulled = $false
        for ($pullAttempt = 1; $pullAttempt -le 4 -and -not $pulled; $pullAttempt++) {
            Write-Step "pulling $image (attempt $pullAttempt)"
            $pullResult = Invoke-Kiri @('pull', $image) -AllowFailure
            if ($pullResult.Code -eq 0) {
                $pulled = $true
                break
            }
            Write-Step "pull failed; retrying after checking the Kiri engine"
            Start-Sleep -Seconds 3
            $stateLine = (Invoke-Kiri @('engine', 'status', '--json') -AllowFailure).Output -join "`n"
            try { $stateJson = $stateLine | ConvertFrom-Json } catch { $stateJson = $null }
            if ($null -eq $stateJson -or $stateJson.state -ne 'running') {
                Invoke-Kiri @('engine', 'start') -AllowFailure | Out-Null
                Start-Sleep -Seconds 2
            }
        }
        if (-not $pulled) { throw "failed to pull $image after 4 attempts: $($pullResult.Output -join ' ')" }
    }
}

$candidateName = 'nats-rs-kiri-smoke'
$referenceName = 'nats-server-kiri-smoke'
$checks = @()
$failure = $null
try {
    Remove-KiriContainer $candidateName
    Remove-KiriContainer $referenceName
    # Kiri's WSL port proxy can briefly retain a published loopback port after
    # prior containers exit; a Windows TcpListener probe is therefore not a
    # reservation. Retry with a fresh distinct set if docker reports a bind race.
    $started = $false
    $refResult = @{ Output = @() }
    for ($attempt = 1; $attempt -le 4 -and -not $started; $attempt++) {
        Remove-KiriContainer $candidateName
        Remove-KiriContainer $referenceName
        $usedPorts = @()
        while ($usedPorts.Count -lt 4) {
            $port = Get-FreeTcpPort
            if ($usedPorts -notcontains $port) { $usedPorts += $port }
        }
        $candClient = $usedPorts[0]; $candMonitor = $usedPorts[1]
        $refClient = $usedPorts[2]; $refMonitor = $usedPorts[3]
        $candResult = Invoke-Kiri @(
            'run', '-d', '--rm', '--name', $candidateName,
            '-p', "127.0.0.1:$($candClient):$($candClient)",
            '-p', "127.0.0.1:$($candMonitor):$($candMonitor)",
            '-v', "${candidate}:/candidate:ro", '--entrypoint', '/candidate',
            'debian:bookworm-slim', '-a', '0.0.0.0', '-p', "$candClient", '-m', "$candMonitor",
            '-n', 'kiri-candidate', '--jetstream', '--store_dir', '/data'
        ) -AllowFailure
        if ($candResult.Code -ne 0) {
            Write-Step "candidate start attempt $attempt failed; retrying with fresh ports"
            continue
        }
        $refResult = Invoke-Kiri @(
            'run', '-d', '--rm', '--name', $referenceName,
            '-p', "127.0.0.1:$($refClient):$($refClient)",
            '-p', "127.0.0.1:$($refMonitor):$($refMonitor)",
            'nats:2.15.4', '-a', '0.0.0.0', '-p', "$refClient", '-m', "$refMonitor",
            '-n', 'kiri-reference', '--jetstream', '--store_dir', '/data'
        ) -AllowFailure
        if ($refResult.Code -ne 0) {
            Write-Step "reference start attempt $attempt failed; retrying with fresh ports"
            Remove-KiriContainer $candidateName
            continue
        }
        $started = $true
    }
    if (-not $started) {
        throw "candidate/reference container did not start after 4 fresh-port attempts: $(($candResult.Output + $refResult.Output) -join ' ')"
    }
    Write-Step "candidate container $($candResult.Output[-1]) client=$candClient monitor=$candMonitor"
    Write-Step "reference container $($refResult.Output[-1]) client=$refClient monitor=$refMonitor"
    Wait-TcpPort $candClient; Wait-TcpPort $candMonitor; Wait-TcpPort $refClient; Wait-TcpPort $refMonitor

    $cand = Invoke-KiriNatsScenario $candClient $candMonitor
    $ref = Invoke-KiriNatsScenario $refClient $refMonitor

    $expectedTranscript = @('PONG', 'PONG', 'MSG foo 1 5', 'hello', 'PONG')
    $checks += [ordered]@{ name = 'protocol-transcript-connect-sub-pub'; passed = (($cand.Transcript -join '|') -eq ($expectedTranscript -join '|')); candidate = $cand.Transcript; referenceExpected = $expectedTranscript }
    $checks += [ordered]@{ name = 'protocol-transcript-candidate-equals-reference'; passed = (($cand.Transcript -join '|') -eq ($ref.Transcript -join '|')); candidate = $cand.Transcript; reference = $ref.Transcript }
    $checks += [ordered]@{ name = 'info-version'; passed = ($cand.Info.version -eq '2.15.4' -and $ref.Info.version -eq '2.15.4'); candidate = $cand.Info.version; reference = $ref.Info.version }

    foreach ($item in @(
        @{ Name = 'jsz-jetstream-on-pristine'; C = (ConvertTo-CanonicalJson $cand.Jsz); R = (ConvertTo-CanonicalJson $ref.Jsz); CVal = $cand.Jsz; RVal = $ref.Jsz },
        @{ Name = 'accountz-g-jetstream-on-after-pub'; C = (ConvertTo-CanonicalJson $cand.AccountzG); R = (ConvertTo-CanonicalJson $ref.AccountzG); CVal = $cand.AccountzG; RVal = $ref.AccountzG },
        @{ Name = 'subsz-g-jetstream-on-stats'; C = (ConvertTo-CanonicalJson $cand.SubszG); R = (ConvertTo-CanonicalJson $ref.SubszG); CVal = $cand.SubszG; RVal = $ref.SubszG }
    )) {
        $checks += [ordered]@{ name = $item.Name; passed = ($item.C -eq $item.R); candidate = $item.CVal; reference = $item.RVal }
    }
    $jszNames = @($cand.Jsz.PSObject.Properties | ForEach-Object { $_.Name })
    $checks += [ordered]@{ name = 'candidate-jsz-js-on-shape'; passed = (($jszNames -notcontains 'disabled') -and $cand.Jsz.accounts -eq 1 -and $cand.Jsz.total -eq 1 -and $cand.Jsz.config.store_dir -eq '/data/jetstream' -and $cand.Jsz.api.level -eq 5); candidate = $cand.Jsz }
    $checks += [ordered]@{ name = 'candidate-accountz-g-stats-after-one-pub'; passed = ($cand.AccountzG.account_detail.subscriptions -eq 6 -and $cand.AccountzG.account_detail.sublist_stats.num_matches -eq 1 -and $cand.AccountzG.account_detail.sublist_stats.num_cache -eq 1 -and $cand.AccountzG.account_detail.sublist_stats.max_fanout -eq 1); candidate = $cand.AccountzG }
    $checks += [ordered]@{ name = 'candidate-subsz-g-stats-after-one-pub'; passed = ($cand.SubszG.num_subscriptions -eq 6 -and $cand.SubszG.num_inserts -eq 6 -and $cand.SubszG.num_matches -eq 1 -and $cand.SubszG.num_cache -eq 1 -and $cand.SubszG.max_fanout -eq 1 -and $cand.SubszG.total -eq 0); candidate = $cand.SubszG }

    $failed = @($checks | Where-Object { -not $_.passed })
    if ($failed.Count -gt 0) { $failure = "failed checks: $((@($failed | ForEach-Object { $_.name })) -join ', ')" }
}
catch {
    $failure = $_.Exception.Message
    $candidateLogs = Get-KiriLogs $candidateName
    $referenceLogs = Get-KiriLogs $referenceName
    Write-Host "--- candidate logs ---`n$candidateLogs"
    Write-Host "--- reference logs ---`n$referenceLogs"
}
finally {
    Remove-KiriContainer $candidateName
    Remove-KiriContainer $referenceName
    if ($RemoveImages) {
        Invoke-Kiri @('rmi', '-f', 'nats:2.15.4', 'debian:bookworm-slim') -AllowFailure | Out-Null
    }
    if ($StopEngineIfStarted -and $startedEngine) {
        Invoke-Kiri @('engine', 'stop') -AllowFailure | Out-Null
    }
}

$report = [ordered]@{
    tool = 'kiri'
    kiri_engine_version = $engineJson.version
    kiri_api_version = $engineJson.api_version
    candidate_binary = $candidate
    images = @('nats:2.15.4', 'debian:bookworm-slim')
    containers_removed = $true
    started_kiri_engine = $startedEngine
    stop_engine_if_started = [bool]$StopEngineIfStarted
    passed = ($null -eq $failure)
    failure = $failure
    checks = $checks
    timestamp_utc = (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ssZ')
}
if ($ReportPath -ne '') {
    $parent = Split-Path -Parent $ReportPath
    if ($parent -and -not (Test-Path -LiteralPath $parent)) { New-Item -ItemType Directory -Force -Path $parent | Out-Null }
    $report | ConvertTo-Json -Depth 30 | Set-Content -LiteralPath $ReportPath -Encoding UTF8
}

foreach ($check in $checks) {
    Write-Host ("[{0}] {1}" -f $(if ($check.passed) { 'PASS' } else { 'FAIL' }), $check.name)
}
if ($null -ne $failure) {
    Write-Host "[kiri-smoke] FAILED: $failure"
    exit 1
}
Write-Host "[kiri-smoke] PASS ($($checks.Count) checks, candidate and nats-server v2.15.4 both ran in Kiri containers)"
exit 0
