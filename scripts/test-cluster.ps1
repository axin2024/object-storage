param(
    [Parameter(Mandatory)][string]$Fixture,
    [Parameter(Mandatory)][string]$MySQLBin,
    [Parameter(Mandatory)][int]$Port,
    [Parameter(Mandatory)][string]$Database,
    [Parameter(Mandatory)][string]$RestoreDatabase,
    [Parameter(Mandatory)][string]$RootPassword,
    [string]$PreviousCLI,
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
$currentCLI = $binary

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

function Start-StorageGateway([int]$ListenerPort, [string]$DSN, [string]$Label, [string]$Cold, [string]$Temporary) {
    $spool = Join-Path $Fixture "$Label-spool"
    $arguments = @('gateway', '-listen', "127.0.0.1:$ListenerPort", '-spool', ('"{0}"' -f $spool))
    if ($Cold) { $arguments += @('-cold-volume', ('"{0}"' -f $Cold), '-restore-volume', ('"{0}"' -f $Temporary)) }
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

function Test-DrainPermissions([string]$NodeName) {
    $secret = [guid]::NewGuid().ToString('N')
    $roles = 'drain_proposer', 'drain_approver', 'drain_reader'
    $readTables = 'object_storage_schema_migrations', 'node_drain_requests', 'nodes', 'replicas'
    $sql = foreach ($role in $roles) {
        "CREATE USER '$role'@'127.0.0.1' IDENTIFIED BY '$secret';"
        foreach ($table in $readTables) { "GRANT SELECT ON $RestoreDatabase.$table TO '$role'@'127.0.0.1';" }
    }
    $sql += @(
        "GRANT INSERT ON $RestoreDatabase.node_drain_requests TO 'drain_proposer'@'127.0.0.1';",
        "GRANT UPDATE (approved_by, approved_at) ON $RestoreDatabase.node_drain_requests TO 'drain_approver'@'127.0.0.1';",
        "GRANT UPDATE (state, drain_started_at, next_drain_at) ON $RestoreDatabase.nodes TO 'drain_approver'@'127.0.0.1';"
    )
    $savedPassword = $env:MYSQL_PWD
    try {
        $env:MYSQL_PWD = $RootPassword
        $sql -join "`n" | & (Join-Path $MySQLBin 'mysql.exe') --no-defaults --protocol=TCP --host=127.0.0.1 "--port=$Port" --user=root
        if ($LASTEXITCODE -ne 0) { throw 'Unable to provision isolated node drain roles' }
    } finally {
        $env:MYSQL_PWD = $savedPassword
    }

    $savedDsn = $env:OBJECT_STORAGE_MYSQL_DSN
    $suffix = ":${secret}@tcp(127.0.0.1:$Port)/$RestoreDatabase"
    try {
        $env:OBJECT_STORAGE_MYSQL_DSN = 'drain_reader' + $suffix
        $null = & $binary node-drain-request $NodeName 'cannot propose' 2>$null
        if ($LASTEXITCODE -eq 0) { throw 'A reader was allowed to request node retirement' }
        $env:OBJECT_STORAGE_MYSQL_DSN = 'drain_proposer' + $suffix
        $pending = Invoke-Storage node-drain-request $NodeName 'Replace the isolated sample node' | ConvertFrom-Json
        if ($pending.state -ne 'pending_approval' -or $pending.requested_by -ne 'drain_proposer@127.0.0.1' -or $pending.approved_by) {
            throw 'The request did not retain the authenticated proposer and pending state'
        }
        $null = & $binary node-drain-approve $NodeName 2>$null
        if ($LASTEXITCODE -eq 0) { throw 'The requester could approve via a request-only account' }
        $env:OBJECT_STORAGE_MYSQL_DSN = 'drain_approver' + $suffix
        $approved = Invoke-Storage node-drain-approve $NodeName | ConvertFrom-Json
        if ($approved.state -ne 'draining' -or $approved.requested_by -ne $pending.requested_by -or $approved.approved_by -ne 'drain_approver@127.0.0.1') {
            throw 'The approval lost its authenticated account or the original requester'
        }
        $env:OBJECT_STORAGE_MYSQL_DSN = 'drain_reader' + $suffix
        $settled = Invoke-Storage node-drain-status $NodeName | ConvertFrom-Json
        if ($settled.approved_at -ne $approved.approved_at) { throw 'A read-only account could not read the durable approval' }
        Save-Evidence -Name 'drain-approval' -Record $settled
        Write-Output 'Node retirement recorded separate MySQL requester and approver accounts, with a read-only status account.'
    } finally {
        $env:OBJECT_STORAGE_MYSQL_DSN = $savedDsn
    }
}

try {
    $env:OBJECT_STORAGE_CLUSTER_KEY = $clusterKey
    $previousVersion = $null
    if ($PreviousCLI) {
        $binary = $PreviousCLI
        $previousVersion = Invoke-Storage version | ConvertFrom-Json
    }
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
    if ($previousVersion) {
        if ($previousVersion.schema -eq 12) {
            $pendingVersion = Invoke-Storage put -if-version 0 archive-files upgrade/pending.bin $sample | ConvertFrom-Json
            $pendingURL = "$env:OBJECT_STORAGE_GATEWAY_URL/v1/buckets/archive-files/delete-batches/v4-pending"
            $selection = @{items=@(@{object_key='upgrade/pending.bin';expected_version=$pendingVersion.version_id})} | ConvertTo-Json -Depth 4
            $pending = Invoke-RestMethod -Method Put -Uri $pendingURL -Headers $headers -ContentType 'application/json' -Body $selection
            if ($pending.state -ne 'prepared') { throw 'The V4 pending batch was not prepared' }
        }
        Stop-StorageProcess $gateway
        if ($previousVersion.schema -eq 12) {
            $backupArgs = @('--no-defaults','--protocol=TCP','--host=127.0.0.1',"--port=$Port",'--user=object_storage_test')
            $oldDump = Join-Path $Fixture 'v4-before-upgrade.sql'
            & (Join-Path $MySQLBin 'mysqldump.exe') @backupArgs --single-transaction --no-tablespaces --hex-blob --set-gtid-purged=OFF $Database "--result-file=$oldDump"
            if ($LASTEXITCODE -ne 0) { throw 'V4 database backup failed' }
            $Database += '_physical'
            Get-Content -LiteralPath $oldDump -Raw -Encoding UTF8 | & (Join-Path $MySQLBin 'mysql.exe') @backupArgs "--database=$Database" --default-character-set=utf8mb4
            if ($LASTEXITCODE -ne 0) { throw 'V4 database restore failed' }
            $liveDsn = $liveDsn.Substring(0,$liveDsn.LastIndexOf('/')+1) + $Database
            $env:OBJECT_STORAGE_MYSQL_DSN = $liveDsn
            foreach ($node in $nodes) {
                Stop-StorageProcess $node.Process
                $copy = Join-Path $Fixture "$($node.Name)-upgrade"
                Copy-Item -LiteralPath $node.Directory -Destination $copy -Recurse
                $node.Directory = $copy
            }
        }
        $binary = $currentCLI
        $schema = Invoke-Storage migrate | ConvertFrom-Json
        if ($schema.version -le $previousVersion.schema) { throw 'The release fixture did not upgrade the previous schema' }
        if ($previousVersion.schema -eq 12) {
            foreach ($node in $nodes) { $node.Process = Start-StorageNode $node $node.Directory "$($node.Name)-upgrade" }
        }
        $gateway = Start-StorageGateway -ListenerPort $gatewayPort -DSN $liveDsn -Label 'gateway-upgraded'
        $upgradedFile = Join-Path $Fixture 'upgraded-12mib.bin'
        $upgraded = Invoke-Storage get -version $version.version_id archive-files samples/three-parts.bin $upgradedFile | ConvertFrom-Json
        $null = Invoke-Storage verify $upgradedFile $originalDigest
        $upgradedHead = Invoke-WebRequest -Method Head -Uri ($env:OBJECT_STORAGE_GATEWAY_URL + $path) -Headers $headers -TimeoutSec 20
        if ($upgradedHead.Headers['X-Object-Version'][0] -ne [string]$version.version_id -or $upgraded.sha256 -ne $originalDigest -or $upgraded.bytes -ne $version.bytes) {
            throw 'The upgraded gateway changed the previous object version, length, or digest'
        }
        Write-Output "Upgraded $($previousVersion.version) schema $($previousVersion.schema) to $($schema.version), preserving version $($version.version_id) and original bytes."
        if ($previousVersion.schema -eq 12) {
            $denied = Invoke-WebRequest -Uri $pendingURL -Headers $otherHeaders -SkipHttpErrorCheck
            $readback = Invoke-RestMethod -Uri $pendingURL -Headers $headers
            $resumed = Invoke-RestMethod -Method Post -Uri "$pendingURL/execute" -Headers $headers
            if ($denied.StatusCode -ne 404 -or $readback.batch_id -ne $pending.batch_id -or $readback.credential_id -ne $credential.id -or
                $readback.state -ne 'prepared' -or $resumed.state -ne 'completed' -or !$resumed.items[0].delete_marker_id) {
                throw 'V4 backup did not preserve the pending task, tenant boundary and completion'
            }
            Write-Output "Restored V4 SQL backup plus three data directories. Batch #$($pending.batch_id) resumed, delete marker #$($resumed.items[0].delete_marker_id), foreign credential returned 404, SHA256 $originalDigest."
        }
    }
    $reportURL = "$env:OBJECT_STORAGE_GATEWAY_URL/v1/buckets/archive-files/object-report.json?key=samples%2Fthree-parts.bin&version_id=$($version.version_id)"
    $reportResponse = Invoke-WebRequest -Uri $reportURL -Headers $headers -TimeoutSec 20
    $objectReport = $reportResponse.Content | ConvertFrom-Json
    $otherReport = Invoke-WebRequest -Uri $reportURL -Headers $otherHeaders -TimeoutSec 20 -SkipHttpErrorCheck
    if ($reportResponse.Headers['Content-Disposition'] -notmatch 'object-report.json' -or $otherReport.StatusCode -ne 404 -or
        $objectReport.version.sha256 -ne $originalDigest -or $objectReport.physical_healthy_bytes -ne 24MB -or
        $objectReport.parts.Count -ne 3 -or @($objectReport.parts | Where-Object { $_.healthy_copies -ne 2 -or $_.replicas.Count -ne 2 }).Count -ne 0) {
        throw 'The version report did not reflect the persisted replica accounting and tenant boundary'
    }
    Save-Evidence -Name 'object-report' -Record $objectReport
    Save-Evidence -Name 'demo' -Record @{
        schema = $schema.version; bytes = $version.bytes; version = $version.version_id; sha256 = $originalDigest
        physical_healthy_bytes = $usage.physical_healthy_bytes; range_status = $part.StatusCode; range_bytes = $part.RawContentStream.Length
        cross_tenant_read_status = $denied.StatusCode; workbench_status = $workbench.StatusCode
        previous_release = $previousVersion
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

    $emptyFile = Join-Path $Fixture 'empty.bin'
    [IO.File]::WriteAllBytes($emptyFile, [byte[]]::new(0))
    $batchVersion = Invoke-Storage put -if-version 0 archive-files samples/empty.bin $emptyFile | ConvertFrom-Json
    $batchURL = "$env:OBJECT_STORAGE_GATEWAY_URL/v1/buckets/archive-files/delete-batches/restore-demo"
    $batchBody = @{items = @(
        @{object_key = 'samples/empty.bin'; expected_version = $batchVersion.version_id},
        @{object_key = 'samples/missing.bin'; expected_version = $batchVersion.version_id}
    )} | ConvertTo-Json -Depth 4 -Compress
    $prepared = Invoke-RestMethod -Method Put -Uri $batchURL -Headers $headers -ContentType 'application/json' -Body $batchBody -TimeoutSec 20
    if ($prepared.state -ne 'prepared' -or $prepared.items[0].state -ne 'not_started') { throw 'The batch was executed before explicit confirmation' }
    $otherBatch = Invoke-WebRequest -Uri $batchURL -Headers $otherHeaders -SkipHttpErrorCheck -TimeoutSec 20
    if ($otherBatch.StatusCode -ne 404) { throw 'A different tenant could load the prepared batch' }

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
    $recovered = Invoke-RestMethod -Uri $batchURL -Headers $headers -TimeoutSec 20
    $resumed = Invoke-RestMethod -Method Post -Uri "$batchURL/execute" -Headers $headers -TimeoutSec 20
    $replayed = Invoke-RestMethod -Method Post -Uri "$batchURL/execute" -Headers $headers -TimeoutSec 20
    if ($recovered.batch_id -ne $prepared.batch_id -or $recovered.state -ne 'prepared' -or $recovered.credential_id -ne $credential.id -or
        $resumed.state -ne 'completed' -or !$resumed.items[0].delete_marker_id -or $resumed.items[1].reason -ne 'NOT_FOUND' -or
        $resumed.items[0].delete_marker_id -ne $replayed.items[0].delete_marker_id) {
        throw 'The restored batch did not preserve identity, selection, and idempotent execution'
    }
    Save-Evidence -Name 'restore' -Record @{
        schema = $schema.version; version = $version.version_id; bytes = $restore.bytes; sha256 = $restore.sha256; copied_nodes = 3
        batch_id = $recovered.batch_id; batch_marker = $resumed.items[0].delete_marker_id; rejected_reason = $resumed.items[1].reason
    }
    Write-Output "Restored MySQL plus three node directories. Version $($version.version_id) matches its original digest."
    Test-DrainPermissions $nodes[-1].Name
    if ($previousVersion) {
        Stop-StorageProcess $restored
        $cold = Join-Path $Fixture 'tier-cold'
        $temporary = Join-Path $Fixture 'tier-temporary'
        $tierGateway = Start-StorageGateway -ListenerPort $gatewayPort -DSN $restoredDsn -Label 'gateway-tiers' -Cold $cold -Temporary $temporary
        $api = "$env:OBJECT_STORAGE_GATEWAY_URL/v1/buckets/archive-files"
        $versionURL = "$api/versions/$($version.version_id)"
        $rates = '{"currency":"CNY","hot_per_gib_day":2,"cold_per_gib_day":1,"restore_per_gib_day":2,"migration_per_gib":0}'
        $null = Invoke-RestMethod -Method Post -Uri "$api/tier-rates" -Headers $headers -ContentType 'application/json' -Body $rates
        $null = Invoke-RestMethod -Method Put -Uri "$versionURL/tags" -Headers $headers -ContentType 'application/json' -Body '{"archive":"yes"}'
        $policy = '{"prefix":"samples/","tag":"archive","value":"yes","minimum_age_days":0,"source":"hot","target":"cold","interval_seconds":3600}'
        $preview = Invoke-RestMethod -Method Post -Uri "$api/tier-policy/preview" -Headers $headers -ContentType 'application/json' -Body $policy
        if ($preview.eligible_count -ne 1 -or $preview.eligible_bytes -ne 12MB) { throw 'The original version was absent from the V4 preview' }
        $published = Invoke-RestMethod -Method Post -Uri "$api/tier-policy" -Headers $headers -ContentType 'application/json' -Body $policy
        $worker = @('tier-worker','-once','-spool',(Join-Path $Fixture 'tier-spool'),'-cold-volume',$cold,'-restore-volume',$temporary)
        $null = Invoke-Storage @worker
        $status = Invoke-RestMethod -Uri "$versionURL/tier" -Headers $headers
        $coldRead = Invoke-WebRequest -Uri ($env:OBJECT_STORAGE_GATEWAY_URL + $path) -Headers $headers -SkipHttpErrorCheck
        if ($status.layer -ne 'cold' -or $coldRead.StatusCode -ne 409 -or (Get-ChildItem -File -LiteralPath $cold).Count -ne 1) {
            throw 'Original object failed cold tier cutover on upgraded metadata'
        }
        $queued = Invoke-RestMethod -Method Post -Uri "$versionURL/tier/restore" -Headers $headers -ContentType 'application/json' -Body '{"window_seconds":60}'
        $replay = Invoke-RestMethod -Method Post -Uri "$versionURL/tier/restore" -Headers $headers -ContentType 'application/json' -Body '{"window_seconds":120}'
        if ($queued.restore.job_id -ne $replay.restore.job_id) { throw 'Restoration was not deduplicated' }
        $null = Invoke-Storage @worker
        $tierFile = Join-Path $Fixture 'tier-restored-12mib.bin'
        $tierDownload = Invoke-Storage get -version $version.version_id archive-files samples/three-parts.bin $tierFile | ConvertFrom-Json
        $null = Invoke-Storage verify $tierFile $originalDigest
        if ($tierDownload.bytes -ne 12MB -or $tierDownload.sha256 -ne $originalDigest -or $tierGateway.HasExited) {
            throw 'Cold tier restoration changed the V3 bytes or checksum'
        }
        $finished = Invoke-RestMethod -Uri "$versionURL/tier" -Headers $headers
        Save-Evidence -Name 'tier-upgrade' -Record @{
            baseline_schema=$previousVersion.schema; schema=$schema.version; version=$version.version_id; sha256=$originalDigest
            policy=$published.policy_id; job=$finished.restore.job_id; available_until=$finished.restore.available_until
            restored_bytes=$tierDownload.bytes; blocked_before_restore=$coldRead.StatusCode
        }
        if ($env:OBJECT_STORAGE_TIER_EVIDENCE) {
            $target = New-Item -Path $env:OBJECT_STORAGE_TIER_EVIDENCE -ItemType Directory -Force
            Copy-Item -LiteralPath (Join-Path $Fixture 'tier-upgrade.json') -Destination $target.FullName
        }
        Write-Output "V4 tier worker migrated V3 version $($version.version_id) and restored its original digest via job $($finished.restore.job_id)."
    }
} finally {
    for ($i = $allProcesses.Count - 1; $i -ge 0; $i--) { Stop-StorageProcess $allProcesses[$i] }
    [Environment]::SetEnvironmentVariable('OBJECT_STORAGE_MYSQL_DSN', $liveDsn, 'Process')
    [Environment]::SetEnvironmentVariable('OBJECT_STORAGE_CLUSTER_KEY', $previousClusterKey, 'Process')
    [Environment]::SetEnvironmentVariable('OBJECT_STORAGE_ACCESS_TOKEN', $previousAccess, 'Process')
    [Environment]::SetEnvironmentVariable('OBJECT_STORAGE_GATEWAY_URL', $previousGateway, 'Process')
}
