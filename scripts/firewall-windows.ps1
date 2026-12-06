<#
.SYNOPSIS
  Allow CachePilot's ports through Windows Defender Firewall (run as Administrator
  on every Windows PC of a LAN cluster).

.EXAMPLE
  .\scripts\firewall-windows.ps1                # default ports 7001, 7101, 7201
  .\scripts\firewall-windows.ps1 -Remove
#>
param([int[]]$Ports = @(7001, 7101, 7201), [switch]$Remove, [string]$Profile = "Private")
$name = "CachePilot"
if ($Remove) {
  Get-NetFirewallRule -DisplayName "$name*" -ErrorAction SilentlyContinue | Remove-NetFirewallRule
  Write-Host "removed $name firewall rules"
  return
}
foreach ($p in $Ports) {
  New-NetFirewallRule -DisplayName "$name TCP $p" -Direction Inbound -Protocol TCP -LocalPort $p -Action Allow -Profile $Profile | Out-Null
  Write-Host "allowed inbound TCP $p ($Profile networks)"
}
Write-Host "Make sure the LAN connection is classified as a Private network (Settings > Network > Properties)."
