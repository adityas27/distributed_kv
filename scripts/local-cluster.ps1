<#
.SYNOPSIS
  Start / stop a local multi-process CachePilot cluster on this PC.

.EXAMPLE
  .\scripts\local-cluster.ps1 start          # nodes 1-3 (configs\local\node1..3.yaml)
  .\scripts\local-cluster.ps1 start -Standby # also node4 as a standby node
  .\scripts\local-cluster.ps1 status
  .\scripts\local-cluster.ps1 kill node2     # hard-kill one node (failure demo)
  .\scripts\local-cluster.ps1 restart node2  # bring it back (recovers from its WAL)
  .\scripts\local-cluster.ps1 stop           # stop everything
  .\scripts\local-cluster.ps1 clean          # stop and delete data\local
#>
param(
  [Parameter(Position = 0)][ValidateSet("start", "stop", "status", "kill", "restart", "clean")][string]$Action = "start",
  [Parameter(Position = 1)][string]$Node = "",
  [switch]$Standby,
  [string]$Origin = ""
)
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
$bin = Join-Path $root "bin\cachepilot.exe"
$logs = Join-Path $root "data\local\logs"
$pidDir = Join-Path $root "data\local\pids"

function Build {
  if (-not (Test-Path $bin) -or (Get-ChildItem cmd, internal -Recurse -Filter *.go | Where-Object { $_.LastWriteTime -gt (Get-Item $bin).LastWriteTime })) {
    Write-Host "building..."
    go build -o bin\ ./cmd/...
    if ($LASTEXITCODE -ne 0) { throw "build failed" }
  }
}

function Start-Node([string]$id) {
  New-Item -ItemType Directory -Force $logs, $pidDir | Out-Null
  $cfg = Join-Path $root "configs\local\$id.yaml"
  $argv = @("--config", "`"$cfg`"")
  if ($Origin) { $argv += @("--origin", $Origin) }
  $p = Start-Process -FilePath $bin -ArgumentList $argv -PassThru -WindowStyle Hidden `
    -RedirectStandardOutput (Join-Path $logs "$id.out.log") -RedirectStandardError (Join-Path $logs "$id.log")
  Set-Content -Path (Join-Path $pidDir "$id.pid") -Value $p.Id
  Write-Host ("started {0} (pid {1})  client 127.0.0.1:700{2}  dashboard http://127.0.0.1:720{2}/" -f $id, $p.Id, $id.Substring(4))
}

function Stop-Node([string]$id) {
  $f = Join-Path $pidDir "$id.pid"
  if (Test-Path $f) {
    $procId = [int](Get-Content $f)
    Stop-Process -Id $procId -Force -ErrorAction SilentlyContinue
    Remove-Item $f
    Write-Host "killed $id (pid $procId)"
  }
}

function Nodes { Get-ChildItem $pidDir -Filter *.pid -ErrorAction SilentlyContinue | ForEach-Object { $_.BaseName } }

switch ($Action) {
  "start" {
    Build
    $ids = @("node1", "node2", "node3")
    if ($Standby) { $ids += "node4" }
    foreach ($id in $ids) { Start-Node $id }
    Start-Sleep -Seconds 2
    Write-Host "`nopen the dashboard: http://127.0.0.1:7201/   or run: bin\cpctl.exe top"
  }
  "kill" { if (-not $Node) { throw "which node?" }; Stop-Node $Node }
  "restart" { if (-not $Node) { throw "which node?" }; Build; Stop-Node $Node; Start-Node $Node }
  "stop" { foreach ($id in Nodes) { Stop-Node $id } }
  "clean" { foreach ($id in Nodes) { Stop-Node $id }; Start-Sleep 1; Remove-Item -Recurse -Force (Join-Path $root "data\local") -ErrorAction SilentlyContinue; Write-Host "removed data\local" }
  "status" {
    foreach ($id in Nodes) {
      $procId = [int](Get-Content (Join-Path $pidDir "$id.pid"))
      $alive = [bool](Get-Process -Id $procId -ErrorAction SilentlyContinue)
      Write-Host ("{0,-6} pid {1,-6} {2}" -f $id, $procId, $(if ($alive) { "running" } else { "exited" }))
    }
    & (Join-Path $root "bin\cpctl.exe") -a 127.0.0.1:7001 status
  }
}
