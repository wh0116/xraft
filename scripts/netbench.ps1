# Cross-process benchmark: three xraft-node processes plus one xraft-bench
# process, so the load generator shares no memory and no channels with the
# servers. This is the harness behind xraft.md section 33.4.
#
#   powershell -File scripts\netbench.ps1 -Groups 8 -Clients 64 -Batch 32 -Pipeline 8
#
# BindHost selects the address the nodes listen on: 127.0.0.1 for loopback, or
# the machine's real NIC address to push the traffic through the network stack.
param(
    [int]$Groups = 8,
    [int]$Clients = 64,
    [int]$Batch = 32,
    [int]$Seconds = 8,
    [int]$Pipeline = 1,
    [int]$Workers = 2,
    [int]$Fsync = 4,
    [int]$Domains = 0,
    [int]$ValueBytes = 128,
    [int]$Warmup = 2,
    [string]$Mode = "closed",
    [int]$Rate = 0,
    [string]$BindHost = "127.0.0.1",
    [int]$MaxConns = 512,
    [int]$Mux = 0,
    [int]$Forward = 0,
    [int]$SnapshotEntries = 0,
    [int]$BasePort = 9000
)

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
$node = Join-Path $root "target\release\xraft-node.exe"
$bench = Join-Path $root "target\release\xraft-bench.exe"
$tmp = Join-Path $root ".tmp\netbench"
if (Test-Path $tmp) { Remove-Item -Recurse -Force $tmp }
New-Item -ItemType Directory -Force -Path $tmp | Out-Null

$procs = @()
$admin = @()
$front = @()
try {
    for ($i = 1; $i -le 3; $i++) {
        $peer = $BasePort + $i
        $adm = $BasePort + 100 + $i
        $fe = $BasePort + 200 + $i
        $peers = @()
        $pfe = @()
        for ($j = 1; $j -le 3; $j++) {
            if ($j -ne $i) {
                $peers += "$j@${BindHost}:$($BasePort + $j)"
                $pfe += "$j@${BindHost}:$($BasePort + 200 + $j)"
            }
        }
        $data = Join-Path $tmp "n$i"
        $args = @(
            "--id=$i",
            "--listen=${BindHost}:$peer",
            "--peers=$($peers -join ',')",
            "--admin=${BindHost}:$adm",
            "--frontend=${BindHost}:$fe",
            "--data=$data",
            "--groups=$Groups",
            "--workers=$Workers",
            "--fsync=$Fsync",
            "--domains=$Domains",
            "--max-conns=$MaxConns",
            "--forward=$Forward",
            "--peer-frontends=$($pfe -join ',')",
            "--snapshot-entries=$SnapshotEntries",
            "--seconds=$($Seconds + $Warmup + 90)"
        )
        $log = Join-Path $tmp "node$i.log"
        $procs += Start-Process -FilePath $node -ArgumentList $args -PassThru -NoNewWindow `
            -RedirectStandardOutput $log -RedirectStandardError (Join-Path $tmp "node$i.err")
        $admin += "${BindHost}:$adm"
        $front += "$i@${BindHost}:$fe"
    }

    # Every node prints one `ready` line once its groups are open.
    $deadline = (Get-Date).AddSeconds(90)
    while ($true) {
        $ready = 0
        for ($i = 1; $i -le 3; $i++) {
            $log = Join-Path $tmp "node$i.log"
            if ((Test-Path $log) -and (Select-String -Path $log -Pattern "^ready " -Quiet)) { $ready++ }
        }
        if ($ready -eq 3) { break }
        if ((Get-Date) -gt $deadline) { throw "nodes did not become ready" }
        Start-Sleep -Milliseconds 100
    }

    $bargs = @(
        "--admin=$($admin -join ',')",
        "--frontends=$($front -join ',')",
        "--groups=$Groups",
        "--clients=$Clients",
        "--batch=$Batch",
        "--seconds=$Seconds",
        "--warmup=$Warmup",
        "--pipeline=$Pipeline",
        "--value-bytes=$ValueBytes",
        "--mode=$Mode",
        "--rate=$Rate",
        "--mux=$Mux"
    )
    Write-Output "=== groups=$Groups clients=$Clients batch=$Batch pipeline=$Pipeline workers=$Workers fsync=$Fsync domains=$Domains mux=$Mux host=$BindHost mode=$Mode rate=$Rate ==="
    & $bench $bargs
}
finally {
    foreach ($p in $procs) {
        if (-not $p.HasExited) { Stop-Process -Id $p.Id -Force -ErrorAction SilentlyContinue }
    }
    Start-Sleep -Milliseconds 300
}