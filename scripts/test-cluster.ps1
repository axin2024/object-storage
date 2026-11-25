param(
    [Parameter(Mandatory)][string]$Fixture,
    [Parameter(Mandatory)][string]$MySQLBin,
    [Parameter(Mandatory)][int]$Port,
    [Parameter(Mandatory)][string]$Database,
    [Parameter(Mandatory)][string]$RestoreDatabase,
    [ValidateSet('Demo', 'Load', 'Serve')][string]$Scenario = 'Demo'
)

$ErrorActionPreference = 'Stop'
if ($PSVersionTable.PSVersion -lt [version]'7.4') {
    throw 'The process demo requires PowerShell 7.4 or later'
}
$binary = Join-Path $Fixture 'object-storage.exe'
$loadBinary = Join-Path $Fixture 'storage-load.exe'
go build -trimpath -o $binary ./cmd/object-storage
if ($LASTEXITCODE -ne 0) { throw 'Building object-storage failed' }
if ($Scenario -eq 'Load') {
    go build -trimpath -o $loadBinary ./cmd/storage-load
    if ($LASTEXITCODE -ne 0) { throw 'Building storage-load failed' }
}

$clusterKey = [Convert]::ToHexString([Security.Cryptography.RandomNumberGenerator]::GetBytes(32)).ToLowerInvariant()
$liveDsn = $env:OBJECT_STORAGE_MYSQL_DSN
$previousClusterKey = $env:OBJECT_STORAGE_CLUSTER_KEY
$previousAccess = $env:OBJECT_STORAGE_ACCESS_TOKEN
$previousGateway = $env:OBJECT_STORAGE_GATEWAY_URL
$allProcesses = [System.Collections.Generic.List[Diagnostics.Process]]::new()
$ports = [System.Collections.Generic.HashSet[int]]::new()

function New-ListenerPort {
    do {
        $listener = [Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback, 0)
        $listener.Start()
        try { $number = $listener.LocalEndpoint.Port } finally { $listener.Stop() }
    } until ($ports.Add($number))
    return $number
}

function Invoke-Storage {
    $result = & $binary @args
    if ($LASTEXITCODE -ne 0) { throw "object-storage $($args[0]) failed" }
    return $result
}

function Wait-StorageHealth([int]$ListenerPort, [Diagnostics.Process]$Process, [string]$Log) {
    for ($attempt = 0; $attempt -lt 40; $attempt++) {
        if ($Process.HasExited) { throw "A service exited early. Read $Log" }
        try {
            $ready = Invoke-WebRequest -Uri "http://127.0.0.1:$ListenerPort/healthz" -TimeoutSec 2 -SkipHttpErrorCheck
            if ($ready.StatusCode -eq 204) { return }
        } catch [System.Net.Http.HttpRequestException] {}
        Start-Sleep -Milliseconds 125
    }
    throw "Service health check on port $ListenerPort timed out. Read $Log"
}

function Start-StorageProcess([string]$Label, [int]$ListenerPort, [string[]]$Arguments, [hashtable]$Environment) {
    $errors = Join-Path $Fixture "$Label.stderr.log"
    $output = Join-Path $Fixture "$Label.stdout.log"
    $process = Start-Process -FilePath $binary -ArgumentList $Arguments -PassThru -WindowStyle Hidden `
        -Environment $Environment -RedirectStandardError $errors -RedirectStandardOutput $output
    $allProcesses.Add($process)
    Wait-StorageHealth -ListenerPort $ListenerPort -Process $process -Log $errors
    return $process
}

function Stop-StorageProcess([Diagnostics.Process]$Process) {
    if (!$Process.HasExited) {
        Stop-Process -InputObject $Process
        if (!$Process.WaitForExit(10000)) { throw 'A fixture process did not stop' }
    }
}

function Start-StorageNode($Node, [string]$Directory, [string]$Label) {
    $private = @{OBJECT_STORAGE_NODE_TOKEN = $Node.Token; OBJECT_STORAGE_MYSQL_DSN = $null; OBJECT_STORAGE_CLUSTER_KEY = $null}
    $arguments = @('node', '-listen', "127.0.0.1:$($Node.Port)", '-data', ('"{0}"' -f $Directory))
    return Start-StorageProcess -Label $Label -ListenerPort $Node.Port -Arguments $arguments -Environment $private
}

function Start-StorageGateway([int]$ListenerPort, [string]$DSN, [string]$Label) {
    $spool = Join-Path $Fixture "$Label-spool"
    $arguments = @('gateway', '-listen', "127.0.0.1:$ListenerPort", '-spool', ('"{0}"' -f $spool))
    $environment = @{OBJECT_STORAGE_MYSQL_DSN = $DSN; OBJECT_STORAGE_CLUSTER_KEY = $clusterKey}
    return Start-StorageProcess -Label $Label -ListenerPort $ListenerPort -Arguments $arguments -Environment $environment
}

function New-Sample([string]$Path, [int]$Parts, [int]$PartBytes) {
    $file = [IO.File]::Create($Path)
    try {
        $chunk = [byte[]]::new($PartBytes)
        for ($part = 1; $part -le $Parts; $part++) {
            [Array]::Fill[byte]($chunk, [byte]$part)
            $file.Write($chunk, 0, $chunk.Length)
        }
    } finally {
        $file.Dispose()
    }
    return (Get-FileHash -LiteralPath $Path -Algorithm SHA256).Hash.ToLowerInvariant()
}

function Save-Evidence([string]$Name, $Record) {
    $Record | ConvertTo-Json -Depth 8 | Set-Content -LiteralPath (Join-Path $Fixture "$Name.json") -Encoding utf8
}

try {
    $env:OBJECT_STORAGE_CLUSTER_KEY = $clusterKey
    $schema = Invoke-Storage migrate | ConvertFrom-Json
    $tenant = Invoke-Storage tenant-create sample-operator 4294967296 | ConvertFrom-Json
    $other = Invoke-Storage tenant-create sample-reader 67108864 | ConvertFrom-Json
    $credential = Invoke-Storage credential-create $tenant.name admin workstation | ConvertFrom-Json
    $otherCredential = Invoke-Storage credential-create $other.name admin comparison | ConvertFrom-Json
    $env:OBJECT_STORAGE_ACCESS_TOKEN = $otherCredential.token
    $null = Invoke-Storage bucket-create archive-files
    $env:OBJECT_STORAGE_ACCESS_TOKEN = $credential.token
    $null = Invoke-Storage bucket-create -retention 86400 archive-files
    $nodes = foreach ($letter in 'a', 'b', 'c') {
        $name = "storage-$letter"
        $listenerPort = New-ListenerPort
        $directory = Join-Path $Fixture $name
        $private = Invoke-Storage node-token $name
        $node = [pscustomobject]@{Name = $name; Port = $listenerPort; Directory = $directory; Token = $private; Process = $null}
        $node.Process = Start-StorageNode -Node $node -Directory $directory -Label $name
        $null = Invoke-Storage node-register -zone "zone-$letter" -capacity 4294967296 $name "http://127.0.0.1:$listenerPort"
        $node
    }
    $gatewayPort = New-ListenerPort
    $gateway = Start-StorageGateway -ListenerPort $gatewayPort -DSN $liveDsn -Label 'gateway'
    $env:OBJECT_STORAGE_GATEWAY_URL = "http://127.0.0.1:$gatewayPort"
    $headers = @{Authorization = "Bearer $($credential.token)"}
    $otherHeaders = @{Authorization = "Bearer $($otherCredential.token)"}
    $sample = Join-Path $Fixture 'sample-12mib.bin'
    $originalDigest = New-Sample -Path $sample -Parts 3 -PartBytes 4MB
    $version = Invoke-Storage put -if-version 0 archive-files samples/three-parts.bin $sample | ConvertFrom-Json
    if ($version.sha256 -ne $originalDigest -or $version.bytes -ne 12MB) { throw 'Published sample does not match local source' }
    $output = Join-Path $Fixture 'download-12mib.bin'
    $received = Invoke-Storage get -version $version.version_id archive-files samples/three-parts.bin $output | ConvertFrom-Json
    $null = Invoke-Storage verify $output $originalDigest
    $contents = Invoke-Storage list archive-files | ConvertFrom-Json
    $usage = Invoke-Storage usage | ConvertFrom-Json
    if ($contents.items[0].version_id -ne $version.version_id -or $received.sha256 -ne $originalDigest -or $usage.physical_healthy_bytes -ne 24MB) {
        throw 'Sample proof did not match object list and replica accounting'
    }
    $path = '/v1/buckets/archive-files/object?key=samples%2Fthree-parts.bin'
    $boundaryHeaders = $headers.Clone()
    $boundaryHeaders.Range = 'bytes=100-199'
    $part = Invoke-WebRequest -Uri ($env:OBJECT_STORAGE_GATEWAY_URL + $path) -Headers $boundaryHeaders -TimeoutSec 20
    $denied = Invoke-WebRequest -Uri ($env:OBJECT_STORAGE_GATEWAY_URL + $path) -Headers $otherHeaders -SkipHttpErrorCheck -TimeoutSec 20
    $workbench = Invoke-WebRequest -Uri $env:OBJECT_STORAGE_GATEWAY_URL -TimeoutSec 20
    if ($part.StatusCode -ne 206 -or $part.RawContentStream.Length -ne 100 -or $denied.StatusCode -ne 404 -or
        $workbench.StatusCode -ne 200 -or $workbench.Content -notmatch '/workbench.js') {
        throw 'Range, tenant isolation, or embedded workbench probe failed'
    }
    Save-Evidence -Name 'demo' -Record @{
        schema = $schema.version; bytes = $version.bytes; version = $version.version_id; sha256 = $originalDigest
        physical_healthy_bytes = $usage.physical_healthy_bytes; range_status = $part.StatusCode; range_bytes = $part.RawContentStream.Length
        cross_tenant_read_status = $denied.StatusCode; workbench_status = $workbench.StatusCode
        go = (go version); platform = [Runtime.InteropServices.RuntimeInformation]::OSDescription
    }
    Write-Output "Verified sample version $($version.version_id) SHA-256 $originalDigest"
    if ($Scenario -eq 'Serve') {
        Write-Output "Workbench $env:OBJECT_STORAGE_GATEWAY_URL"
        Write-Output "Demo access token $($credential.token)"
        Write-Output 'Press Ctrl+C to stop the isolated fixture.'
        while (!$gateway.HasExited) { Start-Sleep -Seconds 1 }
        return
    }
    if ($Scenario -eq 'Load') {
        $repairInput = Join-Path $Fixture 'sample-128mib.bin'
        $repairDigest = New-Sample -Path $repairInput -Parts 1 -PartBytes 128MB
        $repairVersion = Invoke-Storage put -if-version 0 -part-size 134217728 archive-files samples/repair-target.bin $repairInput | ConvertFrom-Json
        if ($repairVersion.sha256 -ne $repairDigest) { throw 'Repair fixture differs from its source' }
        $relative = "blocks/$($tenant.id)/$($repairDigest.Substring(0, 2))/$repairDigest-1"
        $existing = @($nodes | Where-Object { Test-Path -LiteralPath (Join-Path $_.Directory $relative) })
        if ($existing.Count -ne 2) { throw 'Expected two original copies of the repair fixture' }
        $outage = $existing[0]
        $spare = @($nodes | Where-Object { $_.Name -notin $existing.Name })[0]
        $began = [DateTimeOffset]::UtcNow
        Stop-StorageProcess $outage.Process
        $outageDownload = Join-Path $Fixture 'repair-source-read.bin'
        $null = Invoke-Storage get -version $repairVersion.version_id archive-files samples/repair-target.bin $outageDownload
        $null = Invoke-Storage verify $outageDownload $repairDigest
        $repairSpool = Join-Path $Fixture 'repair-spool'
        $check = Invoke-Storage maintenance -once -batch 16 -spool $repairSpool | ConvertFrom-Json
        $newCopy = Join-Path $spare.Directory $relative
        if (!(Test-Path -LiteralPath $newCopy) -or $check.checked_blocks -lt 1) { throw 'The spare node did not receive the verified replica' }
        $null = Invoke-Storage verify $newCopy $repairDigest
        $elapsed = ([DateTimeOffset]::UtcNow - $began).TotalMilliseconds
        if ($elapsed -gt 300000) { throw 'Repair exceeded the five-minute objective' }
        Save-Evidence -Name 'repair' -Record @{
            version = $repairVersion.version_id; input_bytes = 128MB; sha256 = $repairDigest
            unavailable_node = $outage.Name; replacement_node = $spare.Name; milliseconds = [int64]$elapsed
            original_verified_copies = 2; final_verified_live_copies = 2; maintenance = $check
        }
        Write-Output "Repaired 128 MiB in $([int64]$elapsed) ms"
        $outage.Process = Start-StorageNode -Node $outage -Directory $outage.Directory -Label "$($outage.Name)-restarted"
        $null = Invoke-Storage bucket-create load-fixture
        $report = Join-Path $Fixture 'load.json'
        & $loadBinary -gateway $env:OBJECT_STORAGE_GATEWAY_URL -bucket load-fixture -run 'mixed-64' > $report
        if ($LASTEXITCODE -ne 0) { throw "Load workload failed. Read $report" }
        $evidence = Get-Content -LiteralPath $report -Raw | ConvertFrom-Json
        if ($evidence.phases[1].bytes -ne 1GB -or $evidence.phases[2].reads -ne 64) { throw 'Load workload did not cover all planned bytes' }
        Write-Output "Mixed load completed in $($evidence.phases[1].wall_milliseconds) ms. All 64 versions verified."
        return
    }

    Stop-StorageProcess $gateway
    foreach ($node in $nodes) { Stop-StorageProcess $node.Process }
    $clientArgs = @('--no-defaults', '--protocol=TCP', '--host=127.0.0.1', "--port=$Port", '--user=object_storage_test')
    $backup = Join-Path $Fixture 'snapshot.sql'
    $dump = Join-Path $MySQLBin 'mysqldump.exe'
    $mysql = Join-Path $MySQLBin 'mysql.exe'
    & $dump @clientArgs --single-transaction --no-tablespaces --hex-blob --set-gtid-purged=OFF $Database "--result-file=$backup"
    if ($LASTEXITCODE -ne 0) { throw 'MySQL backup failed' }
    Get-Content -LiteralPath $backup -Raw -Encoding UTF8 | & $mysql @clientArgs "--database=$RestoreDatabase" --default-character-set=utf8mb4
    if ($LASTEXITCODE -ne 0) { throw 'MySQL restore failed' }

    foreach ($node in $nodes) {
        $copy = Join-Path $Fixture "$($node.Name)-restored"
        Copy-Item -LiteralPath $node.Directory -Destination $copy -Recurse
        $node.Process = Start-StorageNode -Node $node -Directory $copy -Label "$($node.Name)-restored"
    }
    $restoredDsn = $liveDsn.Substring(0, $liveDsn.LastIndexOf('/') + 1) + $RestoreDatabase
    $env:OBJECT_STORAGE_MYSQL_DSN = $restoredDsn
    $null = Invoke-Storage migrate
    $restored = Start-StorageGateway -ListenerPort $gatewayPort -DSN $restoredDsn -Label 'gateway-restored'
    $restoredFile = Join-Path $Fixture 'restored-12mib.bin'
    $restore = Invoke-Storage get -version $version.version_id archive-files samples/three-parts.bin $restoredFile | ConvertFrom-Json
    $null = Invoke-Storage verify $restoredFile $originalDigest
    if ($restore.sha256 -ne $originalDigest -or $restore.bytes -ne 12MB -or $restored.HasExited) { throw 'Restored replica bytes differ' }
    Save-Evidence -Name 'restore' -Record @{schema = $schema.version; version = $version.version_id; bytes = $restore.bytes; sha256 = $restore.sha256; copied_nodes = 3}
    Write-Output "Restored MySQL plus three node directories. Version $($version.version_id) matches its original digest."
} finally {
    for ($i = $allProcesses.Count - 1; $i -ge 0; $i--) { Stop-StorageProcess $allProcesses[$i] }
    [Environment]::SetEnvironmentVariable('OBJECT_STORAGE_MYSQL_DSN', $liveDsn, 'Process')
    [Environment]::SetEnvironmentVariable('OBJECT_STORAGE_CLUSTER_KEY', $previousClusterKey, 'Process')
    [Environment]::SetEnvironmentVariable('OBJECT_STORAGE_ACCESS_TOKEN', $previousAccess, 'Process')
    [Environment]::SetEnvironmentVariable('OBJECT_STORAGE_GATEWAY_URL', $previousGateway, 'Process')
}
