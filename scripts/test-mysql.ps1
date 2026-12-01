param(
    [Parameter(Mandatory)][string]$MySQLBin,
    [ValidateSet('Integration', 'Demo', 'Load', 'Serve', 'DisasterLoad')][string]$Scenario = 'Integration',
    [string]$PreviousCLI,
    [string]$EvidenceDirectory,
    [string]$BrowserExecutable,
    [string]$PlaywrightModule,
    [switch]$KeepFixture
)

$ErrorActionPreference = 'Stop'
$MySQLBin = (Resolve-Path -LiteralPath $MySQLBin).Path
if ($PreviousCLI) { $PreviousCLI = (Resolve-Path -LiteralPath $PreviousCLI).Path }
$project = Split-Path $PSScriptRoot -Parent
$fixtureRoot = (New-Item -ItemType Directory -Path (Join-Path $project '.local') -Force).FullName
$nonce = [guid]::NewGuid().ToString('N')
$fixture = (New-Item -ItemType Directory -Path (Join-Path $fixtureRoot "mysql-$nonce")).FullName
$data = (New-Item -ItemType Directory -Path (Join-Path $fixture 'data')).FullName
$init = Join-Path $fixture 'init.sql'
$database = 'object_storage_test_' + $nonce.Substring(0, 12)
$restoreDatabase = $database + '_restore'
$peerDatabase = $database + '_peer'
$physicalDatabase = $database + '_physical'
$password = [guid]::NewGuid().ToString('N')
$rootPassword = [guid]::NewGuid().ToString('N')
$mysqld = Join-Path $MySQLBin 'mysqld.exe'
$mysql = Join-Path $MySQLBin 'mysql.exe'
$mysqladmin = Join-Path $MySQLBin 'mysqladmin.exe'
$listener = [Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback, 0)
$server = $null
$originalDSN = [Environment]::GetEnvironmentVariable('OBJECT_STORAGE_TEST_MYSQL_DSN')
$originalUpgradeDSN = [Environment]::GetEnvironmentVariable('OBJECT_STORAGE_TEST_UPGRADE_DSN')
$originalPeerDSN = [Environment]::GetEnvironmentVariable('OBJECT_STORAGE_TEST_PEER_DSN')
$originalPhysicalDSN = [Environment]::GetEnvironmentVariable('OBJECT_STORAGE_TEST_PHYSICAL_DSN')
$originalAppDSN = [Environment]::GetEnvironmentVariable('OBJECT_STORAGE_MYSQL_DSN')
$originalPassword = [Environment]::GetEnvironmentVariable('MYSQL_PWD')
$originalTemp = [Environment]::GetEnvironmentVariable('TMP')
$originalReport = [Environment]::GetEnvironmentVariable('OBJECT_STORAGE_DR_LOAD_REPORT')
$originalBrowserScript = [Environment]::GetEnvironmentVariable('OBJECT_STORAGE_DR_BROWSER_SCRIPT')
$originalBrowserExe = [Environment]::GetEnvironmentVariable('OBJECT_STORAGE_BROWSER_EXECUTABLE')
$originalPlaywright = [Environment]::GetEnvironmentVariable('OBJECT_STORAGE_PLAYWRIGHT_MODULE')
$listener.Start()
try { $port = $listener.LocalEndpoint.Port } finally { $listener.Stop() }

$baseArgs = @('--no-defaults', '--mysqlx=OFF', '--innodb-buffer-pool-size=32M', '--max-connections=48',
    ('--basedir="{0}"' -f (Split-Path $MySQLBin -Parent)), ('--datadir="{0}"' -f $data),
    ('--log-error="{0}/mysql.log"' -f $fixture))
$clientArgs = @('--no-defaults', '--protocol=TCP', '--host=127.0.0.1', "--port=$port")
$locationPushed = $false
try {
    $initialize = Start-Process -FilePath $mysqld -ArgumentList ($baseArgs + '--initialize-insecure') -Wait -PassThru -WindowStyle Hidden
    if ($initialize.ExitCode -ne 0) { throw 'MySQL fixture initialization failed' }
    @"
ALTER USER 'root'@'localhost' IDENTIFIED BY '$rootPassword';
CREATE DATABASE $database CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;
CREATE DATABASE $restoreDatabase CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;
CREATE DATABASE $peerDatabase CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;
CREATE DATABASE $physicalDatabase CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;
CREATE USER 'object_storage_test'@'127.0.0.1' IDENTIFIED BY '$password';
GRANT ALL PRIVILEGES ON $database.* TO 'object_storage_test'@'127.0.0.1';
GRANT ALL PRIVILEGES ON $restoreDatabase.* TO 'object_storage_test'@'127.0.0.1';
GRANT ALL PRIVILEGES ON $peerDatabase.* TO 'object_storage_test'@'127.0.0.1';
GRANT ALL PRIVILEGES ON $physicalDatabase.* TO 'object_storage_test'@'127.0.0.1';
"@ | Set-Content -LiteralPath $init -Encoding ascii
    $server = Start-Process -FilePath $mysqld -ArgumentList ($baseArgs + @('--bind-address=127.0.0.1', "--port=$port", ('--init-file="{0}"' -f $init))) -PassThru -WindowStyle Hidden
    $env:MYSQL_PWD = $password
    $version = $null
    for ($attempt = 0; $attempt -lt 40; $attempt++) {
        if ($server.HasExited) { throw 'MySQL fixture exited before accepting connections' }
        $version = & $mysql @clientArgs --user=object_storage_test "--database=$database" --batch --skip-column-names '--execute=SELECT VERSION()' 2>$null
        if ($LASTEXITCODE -eq 0 -and $version) { break }
        Start-Sleep -Milliseconds 250
    }
    if ($version -notmatch '^8\.4\.') { throw 'A local MySQL 8.4 fixture is required' }
    Remove-Item -LiteralPath $init
    Write-Output "Isolated MySQL $version"
    $env:OBJECT_STORAGE_TEST_MYSQL_DSN = "object_storage_test:$password@tcp(127.0.0.1:$port)/$database"
    Push-Location -LiteralPath $project
    $locationPushed = $true
    if ($Scenario -in 'Integration', 'DisasterLoad') {
        $env:OBJECT_STORAGE_TEST_UPGRADE_DSN = "object_storage_test:$password@tcp(127.0.0.1:$port)/$restoreDatabase"
        $env:OBJECT_STORAGE_TEST_PEER_DSN = "object_storage_test:$password@tcp(127.0.0.1:$port)/$peerDatabase"
        $env:OBJECT_STORAGE_TEST_PHYSICAL_DSN = "object_storage_test:$password@tcp(127.0.0.1:$port)/$physicalDatabase"
        if ($Scenario -eq 'DisasterLoad') {
            if (!$EvidenceDirectory) { throw 'DisasterLoad requires -EvidenceDirectory' }
            $evidence = (New-Item -ItemType Directory -Path $EvidenceDirectory -Force).FullName
            $env:TMP = (New-Item -ItemType Directory -Path (Join-Path $fixture 'disk-fixture')).FullName
            $root = [IO.Path]::GetPathRoot($env:TMP)
            if ([IO.DriveInfo]::new($root).AvailableFreeSpace -lt 50GB) { throw 'DisasterLoad requires 50 GiB of free fixture space' }
            $env:OBJECT_STORAGE_DR_LOAD_REPORT = Join-Path $evidence 'dr-load.json'
            go test ./internal/gateway -run '^TestMySQLDisasterReplicationLoad$' -count=1 -timeout 75m -v
        } else {
            if ($BrowserExecutable) {
                $env:OBJECT_STORAGE_BROWSER_EXECUTABLE = (Resolve-Path -LiteralPath $BrowserExecutable).Path
                $env:OBJECT_STORAGE_DR_BROWSER_SCRIPT = Join-Path $PSScriptRoot 'test-dr-browser.cjs'
                if ($PlaywrightModule) { $env:OBJECT_STORAGE_PLAYWRIGHT_MODULE = (Resolve-Path -LiteralPath $PlaywrightModule).Path }
            }
            go test ./... -count=1 -timeout 3m -v
        }
        if ($LASTEXITCODE -ne 0) { throw 'MySQL integration tests failed' }
    } else {
        $env:OBJECT_STORAGE_MYSQL_DSN = $env:OBJECT_STORAGE_TEST_MYSQL_DSN
        & (Join-Path $PSScriptRoot 'test-cluster.ps1') -Fixture $fixture -MySQLBin $MySQLBin -Port $port `
            -Database $database -RestoreDatabase $restoreDatabase -Scenario $Scenario -RootPassword $rootPassword -PreviousCLI $PreviousCLI
    }
} finally {
    if ($locationPushed) { Pop-Location }
    if (Test-Path -LiteralPath $init) { Remove-Item -LiteralPath $init }
    if ($server -and !$server.HasExited) {
        $env:MYSQL_PWD = $rootPassword
        & $mysqladmin @clientArgs --user=root --connect-timeout=2 shutdown 2>$null
        if (!$server.WaitForExit(5000)) { Stop-Process -InputObject $server }
    }
    [Environment]::SetEnvironmentVariable('MYSQL_PWD', $originalPassword, 'Process')
    [Environment]::SetEnvironmentVariable('TMP', $originalTemp, 'Process')
    [Environment]::SetEnvironmentVariable('OBJECT_STORAGE_DR_LOAD_REPORT', $originalReport, 'Process')
    [Environment]::SetEnvironmentVariable('OBJECT_STORAGE_DR_BROWSER_SCRIPT', $originalBrowserScript, 'Process')
    [Environment]::SetEnvironmentVariable('OBJECT_STORAGE_BROWSER_EXECUTABLE', $originalBrowserExe, 'Process')
    [Environment]::SetEnvironmentVariable('OBJECT_STORAGE_PLAYWRIGHT_MODULE', $originalPlaywright, 'Process')
    [Environment]::SetEnvironmentVariable('OBJECT_STORAGE_TEST_MYSQL_DSN', $originalDSN, 'Process')
    [Environment]::SetEnvironmentVariable('OBJECT_STORAGE_TEST_UPGRADE_DSN', $originalUpgradeDSN, 'Process')
    [Environment]::SetEnvironmentVariable('OBJECT_STORAGE_TEST_PEER_DSN', $originalPeerDSN, 'Process')
    [Environment]::SetEnvironmentVariable('OBJECT_STORAGE_TEST_PHYSICAL_DSN', $originalPhysicalDSN, 'Process')
    [Environment]::SetEnvironmentVariable('OBJECT_STORAGE_MYSQL_DSN', $originalAppDSN, 'Process')
    if (!$KeepFixture -and (Test-Path -LiteralPath $fixture)) {
        $absolute = (Resolve-Path -LiteralPath $fixture).Path
        if ((Split-Path -Parent $absolute) -eq $fixtureRoot -and (Split-Path -Leaf $absolute) -eq "mysql-$nonce") {
            Remove-Item -LiteralPath $absolute -Recurse -Force
        } else {
            throw 'Test fixture cleanup stopped because its path changed'
        }
    } elseif ($KeepFixture) {
        Write-Output "Fixture evidence retained under $fixture"
    }
}
