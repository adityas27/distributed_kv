<#
.SYNOPSIS
  Guided exhibition demo of CachePilot on one PC (4 local processes + a
  simulated origin database). Open http://127.0.0.1:7201/ next to this window.

  For the three-PC version, run the same steps with -Nodes pointing at the
  PCs' client addresses (see docs/EXHIBITION.md).

.EXAMPLE
  .\scripts\demo.ps1
  .\scripts\demo.ps1 -NoPause          # run straight through (rehearsal)
  .\scripts\demo.ps1 -Nodes 192.168.1.101:7001,192.168.1.102:7001,192.168.1.103:7001 -External
#>
param(
  [string[]]$Nodes = @("127.0.0.1:7001", "127.0.0.1:7002", "127.0.0.1:7003"),
  [switch]$External,   # nodes are already running elsewhere (multi-PC)
  [switch]$NoPause
)
$ErrorActionPreference = "Continue"
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
$cpctl = Join-Path $root "bin\cpctl.exe"
$bench = Join-Path $root "bin\cpbench.exe"
$n1, $n2, $n3 = $Nodes

function Step([string]$title, [string]$explain) {
  Write-Host ""
  Write-Host ("=" * 78) -ForegroundColor DarkGray
  Write-Host "  $title" -ForegroundColor Cyan
  Write-Host "  $explain" -ForegroundColor Gray
  Write-Host ("=" * 78) -ForegroundColor DarkGray
  if (-not $NoPause) { Read-Host "  press Enter to run" | Out-Null }
}
function Invoke-Cpctl([string]$addr, [string[]]$cmd) {
  Write-Host ("  cpctl -a {0} {1}" -f $addr, ($cmd -join " ")) -ForegroundColor Yellow
  & $cpctl -a $addr @cmd
}

if (-not $External) {
  Write-Host "building and starting a local cluster (3 active nodes + 1 standby + origin DB)..."
  go build -o bin\ ./cmd/...
  & .\scripts\local-cluster.ps1 clean | Out-Null
  $origin = Start-Process -FilePath (Join-Path $root "bin\cporigin.exe") -ArgumentList @("-addr", "127.0.0.1:7300", "-latency", "5ms") -PassThru -WindowStyle Hidden
  & .\scripts\local-cluster.ps1 start -Standby -Origin "http://127.0.0.1:7300/kv/{key}"
  Start-Sleep -Seconds 3
}

Step "1. Three-node distributed operation" "The cluster formed through seed nodes; each node owns ~1/3 of the hash ring."
Invoke-Cpctl $n1 @("status")

Step "2. Cross-node access and replication" "Write through node1, read through node3. Each key is stored on 2 nodes (replication factor 2)."
foreach ($i in 1..20) { & $cpctl -a $n1 SET "user:$i" "{`"name`":`"user $i`"}" | Out-Null }
Invoke-Cpctl $n3 @("GET", "user:7")
Invoke-Cpctl $n2 @("GET", "user:13")
foreach ($a in $Nodes) { Write-Host ("  {0} holds {1} keys" -f $a, (& $cpctl -a $a DBSIZE)) }
Write-Host "  20 keys x 2 copies = 40 copies across the nodes" -ForegroundColor Green

Step "3. Hot-key detection and automatic replica allocation" "Hammer one key through node1. The intelligence layer detects it, copies it to EVERY node, and node1 then serves it locally (no forwarding hop)."
& $cpctl -a $n1 SET "product:42" "limited-edition sneaker" | Out-Null
Invoke-Cpctl $n1 @("hot", "-n", "60000", "-c", "8", "product:42")
Start-Sleep -Seconds 2
Invoke-Cpctl $n1 @("status")
Write-Host "  -> see 'hot keys' and 'Intelligence decisions' on the dashboard" -ForegroundColor Green

Step "4. Node failure" "Hard-kill node2 (no goodbye). After ~5s it is declared dead, the ring shrinks, replicas take over and the replication factor is restored."
if ($External) { Read-Host "  pull the network cable / close node2 on its PC, then press Enter" | Out-Null } else { & .\scripts\local-cluster.ps1 kill node2 }
Start-Sleep -Seconds 7
Invoke-Cpctl $n1 @("status")
$ok = 0; foreach ($i in 1..20) { if ((& $cpctl -a $n3 GET "user:$i") -match "user $i") { $ok++ } }
Write-Host "  $ok / 20 keys still readable after the failure" -ForegroundColor Green

Step "5. Recovery" "Restart node2. It recovers its data from its write-ahead log, rejoins, and receives the writes it missed."
& $cpctl -a $n1 SET "user:7" "updated-while-node2-was-down" | Out-Null
if ($External) { Read-Host "  restart node2 on its PC, then press Enter" | Out-Null } else { & .\scripts\local-cluster.ps1 restart node2 }
Start-Sleep -Seconds 4
Invoke-Cpctl $n2 @("GET", "user:7")
Invoke-Cpctl $n1 @("status")

Step "6. Dynamic node joining, predictive auto-scaling and rebalancing" "Generate heavy load. The leader forecasts load (Holt trend model), sees capacity running out, activates the cheapest standby node, and keys rebalance onto it."
Start-Job -ScriptBlock { param($b, $a) & $b -addrs $a -clients 64 -duration 35s -dist zipf -keys 50000 -read 0.8 } -ArgumentList $bench, ($Nodes -join ",") | Out-Null
for ($i = 0; $i -lt 8; $i++) { Start-Sleep -Seconds 5; Invoke-Cpctl $n1 @("status") | Select-String -Pattern "node|autoscale|scale-" }
Get-Job | Wait-Job | Remove-Job

Step "7. Predictive prewarming" "Sessions read profile -> orders -> cart -> recs. The Markov model learns these sequences; when a profile is read, the likely next keys are fetched from the (slow) origin before the client asks for them."
& $bench -addrs ($Nodes -join ",") -clients 16 -duration 15s -warmup 3s -dist sequence -keys 2000 -preload=false
Write-Host "  -> compare 'prefetch_loaded' / 'prefetch_hits' on the dashboard node cards" -ForegroundColor Green

Step "8. Performance: intelligence disabled vs enabled" "Full, reproducible results are in docs/BENCHMARKS.md (scripts/bench.ps1). Quick hot-key comparison:"
Get-Content (Join-Path $root "docs\BENCHMARKS.md") -ErrorAction SilentlyContinue | Select-String -Pattern "^\| B-" | ForEach-Object { Write-Host "  $($_.Line)" }

Write-Host "`nDemo complete. Stop the local cluster with: .\scripts\local-cluster.ps1 stop" -ForegroundColor Cyan
if (-not $External -and $origin) { Stop-Process -Id $origin.Id -Force -ErrorAction SilentlyContinue }
