# Deployment

CachePilot is a single static binary per platform. Build it once with Go
1.23+ (developed with Go 1.27):

```bash
go build -o bin/ ./cmd/...            # cachepilot, cpctl, cpbench, cporigin
# cross-compile for another PC:
GOOS=linux   GOARCH=amd64 go build -o bin/linux/   ./cmd/...
GOOS=windows GOARCH=amd64 go build -o bin/windows/ ./cmd/...
GOOS=darwin  GOARCH=arm64 go build -o bin/mac/     ./cmd/...
```

Copy `bin/<platform>/cachepilot` and one YAML file to each machine — no
runtime dependencies.

## 1. Single node

```bash
./bin/cachepilot --config configs/single.yaml
redis-cli -p 7001 SET greeting hello      # any Redis client works
./bin/cpctl -a 127.0.0.1:7001 GET greeting
# dashboard: http://127.0.0.1:7201/
```

## 2. Several nodes on one PC (separate processes)

```powershell
.\scripts\local-cluster.ps1 start            # node1..3 on ports 7001-7003 / 7101-7103 / 7201-7203
.\scripts\local-cluster.ps1 start -Standby   # plus node4 as standby
.\scripts\local-cluster.ps1 kill node2       # failure
.\scripts\local-cluster.ps1 restart node2    # recovery
.\scripts\local-cluster.ps1 stop
```

Linux/macOS: `scripts/local-cluster.sh start [--standby]`, same sub-commands.

## 3. Three PCs on a LAN

### Prerequisites

* The three PCs are on the same network and can ping each other.
* Pick the IPs (examples below use `192.168.1.101`, `.102`, `.103`). Use a
  DHCP reservation or a static IP so they do not change during the exhibition.
* Clocks need not be synchronised for correctness (versions use a hybrid
  logical clock and TTLs travel as relative durations), but NTP is still
  recommended so logs line up.

### Open the ports

Each node needs inbound TCP on its client, cluster and HTTP ports
(defaults 7001, 7101, 7201).

* **Windows** (PowerShell as Administrator): `.\scripts\firewall-windows.ps1`
  and make sure the network is classified as *Private*.
* **Linux (ufw)**: `sudo ufw allow 7001,7101,7201/tcp`
* **Linux (firewalld)**: `sudo firewall-cmd --add-port={7001,7101,7201}/tcp --permanent && sudo firewall-cmd --reload`
* **macOS**: allow `cachepilot` when the firewall prompt appears.

### Configure

On each PC edit its file (`configs/node1.yaml` on PC 1, and so on):

```yaml
network:
  bind_addr: 0.0.0.0
  advertise_addr: 192.168.1.101   # THIS PC's IP
cluster:
  seeds: ["192.168.1.101:7101", "192.168.1.102:7101", "192.168.1.103:7101"]
```

Or keep the file unchanged and override per PC:

```bash
# PC 1
cachepilot --config configs/node1.yaml --advertise 192.168.1.101 --seeds 192.168.1.101:7101,192.168.1.102:7101,192.168.1.103:7101
# PC 2
cachepilot --config configs/node2.yaml --advertise 192.168.1.102 --seeds 192.168.1.101:7101,192.168.1.102:7101,192.168.1.103:7101
# PC 3
cachepilot --config configs/node3.yaml --advertise 192.168.1.103 --seeds 192.168.1.101:7101,192.168.1.102:7101,192.168.1.103:7101
```

Start order does not matter: a node retries its seeds until it finds the
cluster. Listing all three PCs as seeds on all PCs means any one of them can
be restarted alone.

### Verify

```bash
cpctl -a 192.168.1.101:7001 status       # all three nodes alive, ring of 3
cpctl -a 192.168.1.101:7001 SET demo hello
cpctl -a 192.168.1.103:7001 GET demo      # read through another PC
```

Open `http://192.168.1.101:7201/` from any machine on the LAN.

### Troubleshooting

| Symptom | Likely cause |
|---|---|
| node stays alone (`ring [node1]`) | seeds wrong, or firewall blocks the cluster port on the *other* PCs |
| peers flap between alive and suspect | Wi-Fi power saving / weak signal; use wired LAN or raise `suspect_timeout`/`dead_timeout` |
| status shows peer `client` address `127.0.0.1:…` | `advertise_addr` not set on that PC and auto-detection picked loopback; set it explicitly |
| "another node is using this node's ID" in logs | two PCs started with the same `node.id` |
| reads OK but writes return `TRYAGAIN` | a primary just failed; writes resume once it is declared dead (`dead_timeout`) |

## 4. Optional: standby node and autoscaling

Start a 4th PC with `configs/node4-standby.yaml`. It joins the cluster, can
serve clients (forwarding everything), but owns no data. When the leader
forecasts load above `high_watermark` of capacity it activates the cheapest
standby; when load stays below `low_watermark` it returns the most expensive
node to standby. Manual control:

```bash
cpctl -a 192.168.1.101:7001 role node4 active
cpctl -a 192.168.1.101:7001 role node4 standby
```

To provision real machines instead, set `autoscale.scale_out_command` /
`scale_in_command` (shell commands run by the leader).

## 5. Read-through origin (optional)

Point `origin.url` at an HTTP endpoint that returns a key's value (200) or
404. On a miss the key's primary fetches it, caches it and replicates it.
This also enables predictive prewarming and refresh-ahead. For demos:

```bash
cporigin -addr 0.0.0.0:7300 -latency 20ms
cachepilot ... --origin http://<origin-host>:7300/kv/{key}
```

## 6. Shutdown

* `Ctrl+C` / `SIGTERM`: graceful — the node leaves the ring, hands its keys to
  the remaining owners, announces its departure, takes a final snapshot.
* `--no-handoff`: graceful but without data handoff (faster restarts when the
  node is coming straight back; its replicas keep serving meanwhile).
* `POST /api/admin/leave`: graceful leave triggered remotely.
* A crash or `kill -9` loses nothing that was acknowledged (with
  `fsync: everysec`, up to ~1 s on power loss); the node recovers from its WAL
  and catches up from its peers when it restarts.
