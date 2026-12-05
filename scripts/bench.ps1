<#
.SYNOPSIS
  Reproducible CachePilot benchmark suite (Windows / PowerShell 5.1+).

.DESCRIPTION
  Builds the binaries, then runs each scenario with freshly started servers:
    A  single node: CachePilot intelligence off / monitor / active vs Redis
       (in-memory, no persistence) plus WAL(everysec) vs Redis AOF(everysec)
    B  3-node cluster, hot-key workload: intelligence off vs active
    C  replication overhead: RF=1, RF=2 async, RF=2 sync (write-heavy)
    D  scaling: 1 node vs 3 nodes (cluster-aware client)
    E  prewarming: read-through origin with TTL, session workload, off vs active
    F  changing workload (shifting hot set) under memory pressure: lru / lfu / adaptive+active

  Results (JSON per run + server CPU/RSS) go to bench-results\<timestamp>\ and a
  Markdown summary is printed at the end (cpbench -report).

.PARAMETER Rounds
  Each scenario's variants are run this many times, interleaved, with the
  order reversed on alternate rounds so that thermal throttling or background
  load does not favour one variant. The report shows per-run rows and medians.

.PARAMETER Redis
  Path to redis-server.exe. Scenario A's Redis runs are skipped if not found.
#>
param(
  [int]$Duration = 15,
  [int]$Clients = 50,
  [string]$Redis = "",
  [string]$Only = "ABCDEF",
  [int]$Rounds = 3
)
$ErrorActionPreference = "Continue"  # native tools write progress to stderr
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
$stamp = Get-Date -Format "yyyyMMdd-HHmmss"
$out = Join-Path $root "bench-results\$stamp"
New-Item -ItemType Directory -Force $out | Out-Null
$bin = Join-Path $root "bin"

Write-Host "building binaries..."
go build -o $bin\ ./cmd/...
if ($LASTEXITCODE -ne 0) { throw "build failed" }
$cp = Join-Path $bin "cachepilot.exe"
$bench = Join-Path $bin "cpbench.exe"
$origin = Join-Path $bin "cporigin.exe"
if (-not $Redis) {
  $found = Get-ChildItem "$env:USERPROFILE\sdk\redis" -Recurse -Filter redis-server.exe -ErrorAction SilentlyContinue | Select-Object -First 1
  if ($found) { $Redis = $found.FullName }
}

# --- environment record -------------------------------------------------------
$cpu = Get-CimInstance Win32_Processor | Select-Object -First 1
$env_ = [ordered]@{
  timestamp = (Get-Date).ToString("o"); host_cpu = $cpu.Name.Trim(); cores = $cpu.NumberOfCores
  logical_processors = $cpu.NumberOfLogicalProcessors
  ram_gb = [math]::Round((Get-CimInstance Win32_ComputerSystem).TotalPhysicalMemory / 1GB, 1)
  os = (Get-CimInstance Win32_OperatingSystem).Caption; go = (go version)
  redis = if ($Redis) { (& $Redis --version) } else { "not available" }
  duration_s = $Duration; clients = $Clients
  note = "client and servers on the same machine (loopback); absolute numbers are machine-specific"
}
$env_ | ConvertTo-Json | Set-Content -Encoding utf8 (Join-Path $out "environment.txt")

# --- helpers -------------------------------------------------------------------
$script:procs = @()
function Start-Server([string]$name, [string]$exe, [string[]]$argv) {
  $log = Join-Path $out "$name.log"
  $p = Start-Process -FilePath $exe -ArgumentList $argv -PassThru -WindowStyle Hidden `
       -RedirectStandardOutput $log -RedirectStandardError "$log.err"
  $script:procs += $p
  return $p
}
function Stop-Servers {
  foreach ($p in $script:procs) { if (-not $p.HasExited) { Stop-Process -Id $p.Id -Force -ErrorAction SilentlyContinue } }
  $script:procs = @()
  Start-Sleep -Milliseconds 800
}
function Wait-Port([int]$port) {
  for ($i = 0; $i -lt 100; $i++) {
    try { $c = New-Object Net.Sockets.TcpClient("127.0.0.1", $port); $c.Close(); return } catch { Start-Sleep -Milliseconds 100 }
  }
  throw "port $port did not open"
}
# Run $body for each variant, $Rounds times, alternating the order.
function Run-Rounds([object[]]$variants, [scriptblock]$body) {
  for ($r = 1; $r -le $Rounds; $r++) {
    $list = @($variants)
    if ($r % 2 -eq 0) { [array]::Reverse($list) }
    foreach ($v in $list) { & $body $v "-r$r" }
  }
}
function Write-Yaml([string]$name, [string]$body) {
  $p = Join-Path $out "$name.yaml"
  Set-Content -Encoding ascii -Path $p -Value $body
  return $p
}
function Node-Yaml([string]$id, [int]$i, [int]$n, [hashtable]$o) {
  $seeds = (1..$n | ForEach-Object { "`"127.0.0.1:$(7500 + $_)`"" }) -join ", "
  $rf = if ($o.rf) { $o.rf } else { 2 }
  $mode = if ($o.mode) { $o.mode } else { "sync" }
  $intel = if ($o.intel) { $o.intel } else { "off" }
  $evict = if ($o.evict) { $o.evict } else { "lru" }
  $mem = if ($o.mem) { $o.mem } else { "1GB" }
  $persist = if ($o.persist) { "true" } else { "false" }
  $sample = if ($o.sample) { $o.sample } else { "0.25" }
  $originYaml = if ($o.origin) { "origin: {url: `"$($o.origin)`", ttl: $($o.originTTL), timeout: 1s}" } else { "" }
  return Write-Yaml "$($o.tag)-$id" @"
node: {id: $id, data_dir: "$($out -replace '\\','/')/data/$($o.tag)-$id"}
network: {bind_addr: 127.0.0.1, advertise_addr: 127.0.0.1, client_port: $(7400 + $i), cluster_port: $(7500 + $i), http_port: $(7600 + $i)}
cluster: {seeds: [$seeds], replication_factor: $rf, replication_mode: $mode}
cache: {max_memory: $mem, eviction_policy: $evict}
persistence: {enabled: $persist, fsync: everysec}
intelligence: {mode: $intel, sample_rate: $sample, prewarm: {enabled: $(if ($o.origin) { "true" } else { "false" })}, autoscale: {enabled: false}}
$originYaml
log: {level: warn}
"@
}
function Start-Cluster([int]$n, [hashtable]$o) {
  for ($i = 1; $i -le $n; $i++) {
    $cfg = Node-Yaml "n$i" $i $n $o
    Start-Server "$($o.tag)-n$i" $cp @("--config", "`"$cfg`"") | Out-Null
  }
  for ($i = 1; $i -le $n; $i++) { Wait-Port (7400 + $i) }
  Start-Sleep -Seconds 2   # membership convergence
  return (1..$n | ForEach-Object { "127.0.0.1:$(7400 + $_)" }) -join ","
}
# Sum of selected server-side counters across CachePilot nodes (HTTP port =
# client port + 200). Returns $null for Redis.
function Get-ServerCounters([string]$addrs) {
  $sum = [ordered]@{ hits = 0.0; misses = 0.0; origin_fetches = 0.0; prefetch_loaded = 0.0; prefetch_hits = 0.0; forwarded = 0.0; hot_local_reads = 0.0 }
  $any = $false
  foreach ($a in $addrs.Split(",")) {
    $port = [int]$a.Split(":")[1]
    if ($port -lt 7401 -or $port -gt 7409) { continue }
    try { $st = Invoke-RestMethod -TimeoutSec 3 "http://127.0.0.1:$($port + 200)/api/node" } catch { continue }
    $any = $true
    $sum.hits += $st.engine.hits; $sum.misses += $st.engine.misses
    foreach ($k in "origin_fetches", "prefetch_loaded", "prefetch_hits", "forwarded", "hot_local_reads") { $sum[$k] += $st.counters.$k }
  }
  if ($any) { return $sum } else { return $null }
}
function Measure-Run([string]$name, [string]$addrs, [string[]]$extra, [switch]$NoPreload) {
  $common = @("-addrs", $addrs, "-clients", $Clients, "-duration", "$($Duration)s")
  if (-not $NoPreload) { & $bench @common @extra -preload-only | Out-Null }
  $servers = $script:procs | Where-Object { $_.ProcessName -ne "cporigin" -and -not $_.HasExited }
  foreach ($p in $servers) { $p.Refresh() }
  $cpu0 = ($servers | ForEach-Object { $_.TotalProcessorTime.TotalSeconds } | Measure-Object -Sum).Sum
  $sc0 = Get-ServerCounters $addrs
  $t0 = Get-Date
  & $bench @common @extra "-preload=false" -name $name -json (Join-Path $out "$name.json")
  $wall = ((Get-Date) - $t0).TotalSeconds
  foreach ($p in $servers) { $p.Refresh() }
  $cpu1 = ($servers | ForEach-Object { $_.TotalProcessorTime.TotalSeconds } | Measure-Object -Sum).Sum
  $peak = ($servers | ForEach-Object { $_.PeakWorkingSet64 } | Measure-Object -Sum).Sum / 1MB
  $sc1 = Get-ServerCounters $addrs
  $server = $null
  if ($sc0 -and $sc1) {
    $server = [ordered]@{}
    foreach ($k in $sc1.Keys) { $server[$k] = $sc1[$k] - $sc0[$k] }
  }
  [ordered]@{ cpu_seconds = [math]::Round($cpu1 - $cpu0, 2); wall_seconds = [math]::Round($wall, 2);
              peak_rss_mib = [math]::Round($peak, 1); processes = @($servers).Count; server = $server } |
    ConvertTo-Json | Set-Content -Encoding ascii (Join-Path $out "$name.res.json")
}

try {
  # ---- A: single node vs Redis ---------------------------------------------------
  # NOTE: the Redis available natively on Windows is a community port; the
  # authoritative Redis comparison is scripts/bench-redis-linux.sh.
  if ($Only.Contains("A")) {
    $w = @("-dist", "zipf", "-read", "0.9", "-keys", "100000", "-value", "128")
    $variants = @("off", "monitor", "active")
    if ($Redis) { $variants += "redis" }
    Run-Rounds $variants {
      param($v, $sfx)
      if ($v -eq "redis") {
        Start-Server "A-redis" $Redis @("--port", "7490", "--save", "`"`"", "--appendonly", "no") | Out-Null
        Wait-Port 7490
        Measure-Run "A1-redis-windows-port$sfx" "127.0.0.1:7490" $w
      } else {
        $a = Start-Cluster 1 @{ tag = "A-$v"; rf = 1; intel = $v }
        Measure-Run "A1-cachepilot-intel-$v$sfx" $a $w
      }
      Stop-Servers
    }
  }

  # ---- B: hot keys on a 3-node cluster ----------------------------------------------
  if ($Only.Contains("B")) {
    $w = @("-dist", "hotkey", "-hot-frac", "0.5", "-hot-keys", "3", "-read", "0.95", "-keys", "100000", "-warmup", "4s")
    Run-Rounds @("off", "active") {
      param($mode, $sfx)
      $a = Start-Cluster 3 @{ tag = "B-$mode"; intel = $mode }
      Measure-Run "B-hotkey-3node-intel-$mode$sfx" $a $w
      Stop-Servers
    }
  }

  # ---- C: replication overhead (write-heavy) --------------------------------------
  if ($Only.Contains("C")) {
    $w = @("-dist", "uniform", "-read", "0.1", "-keys", "100000", "-cluster")
    Run-Rounds @(@{tag = "C-rf1"; rf = 1}, @{tag = "C-rf2-async"; rf = 2; mode = "async"}, @{tag = "C-rf2-sync"; rf = 2; mode = "sync"}) {
      param($c, $sfx)
      $a = Start-Cluster 3 $c
      Measure-Run "$($c.tag)-writeheavy-3node$sfx" $a $w
      Stop-Servers
    }
  }

  # ---- D: scaling (cluster-aware client, same machine) ----------------------------
  if ($Only.Contains("D")) {
    $w = @("-dist", "uniform", "-read", "0.9", "-keys", "100000", "-cluster")
    Run-Rounds @(1, 3) {
      param($n, $sfx)
      $a = Start-Cluster $n @{ tag = "D-$n"; rf = 1 }
      Measure-Run "D-scaling-$($n)node-rf1$sfx" $a $w
      Stop-Servers
    }
  }

  # ---- E: predictive prewarming with a slow origin ------------------------------
  if ($Only.Contains("E")) {
    $w = @("-dist", "sequence", "-seq-len", "4", "-keys", "20000", "-zipf", "1.1", "-clients", "32", "-warmup", "3s")
    Run-Rounds @("off", "active") {
      param($mode, $sfx)
      Start-Server "E-origin-$mode" $origin @("-addr", "127.0.0.1:7390", "-latency", "2ms") | Out-Null
      Wait-Port 7390
      $a = Start-Cluster 1 @{ tag = "E-$mode"; rf = 1; intel = $mode; sample = "1.0"; origin = "http://127.0.0.1:7390/kv/{key}"; originTTL = "3s" }
      Measure-Run "E-prewarm-origin-intel-$mode$sfx" $a $w -NoPreload
      Stop-Servers
    }
  }

  # ---- F: shifting hot set under memory pressure ----------------------------------
  if ($Only.Contains("F")) {
    $w = @("-dist", "shifting", "-shift-every", "5s", "-zipf", "1.05", "-keys", "200000", "-read", "1.0", "-cache-aside", "-warmup", "2s")
    Run-Rounds @(@{tag = "F-lru"; evict = "lru"; intel = "off"}, @{tag = "F-lfu"; evict = "lfu"; intel = "off"}, @{tag = "F-adaptive"; evict = "adaptive"; intel = "active"}) {
      param($c, $sfx)
      $c = $c.Clone(); $c.rf = 1; $c.mem = "12MB"
      $a = Start-Cluster 1 $c
      Measure-Run "$($c.tag)-shifting-12MB$sfx" $a $w -NoPreload
      Stop-Servers
    }
  }
}
finally {
  Stop-Servers
}

Write-Host "`nresults in $out`n"
& $bench -report $out | Tee-Object -FilePath (Join-Path $out "summary.md")
