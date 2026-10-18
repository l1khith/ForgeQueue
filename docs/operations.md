# ForgeQueue — Day-Two Operations & Production Runbook

**Document Version:** 1.0.0  
**Target Audience:** SREs, DevOps Engineers, Infrastructure Operators  

---

## 1. Quickstart & Deployment

### 1.1 Local Bare-Metal / Native Service
```bash
# Build the production release binary
cargo build --release --workspace

# Start the broker with persistent storage
FORGEQUEUE_HOST=0.0.0.0 \
FORGEQUEUE_PORT=3000 \
FORGEQUEUE_TCP_PORT=9092 \
FORGEQUEUE_DATA_DIR=/var/data/forgequeue \
./target/release/forgequeue
```

### 1.2 Podman Rootless Deployment (Recommended)

ForgeQueue natively supports rootless Podman execution with unprivileged containers (UID 10001):

#### Approach A: Podman Compose (Broker + Prometheus + Grafana)
```bash
cd deploy/podman
podman compose up -d

# Check cluster logs
podman compose logs -f forgequeue

# Verify service ports:
# - ForgeQueue Web Console & Health: http://localhost:3000
# - ForgeQueue TCP Data Plane: tcp://localhost:9092
# - Prometheus Metrics: http://localhost:9090
# - Grafana Dashboards: http://localhost:3001 (User: admin, Pass: admin)
```

#### Approach B: Podman Kube Play (Kubernetes Pod Specification)
```bash
# Build local rootless container
podman build -t localhost/forgequeue:latest -f deploy/podman/Containerfile .

# Launch unified localhost Pod (ForgeQueue + Prometheus + Grafana)
podman play kube deploy/podman/forgequeue-pod.yaml

# To tear down
podman play kube --down deploy/podman/forgequeue-pod.yaml
```

#### Approach C: Production Podman Quadlet (systemd)
```bash
# Copy Quadlet unit files to user systemd directory
mkdir -p ~/.config/containers/systemd/
cp deploy/podman/quadlet/* ~/.config/containers/systemd/

# Reload systemd generator and start Podman pod
systemctl --user daemon-reload
systemctl --user start forgequeue.pod

# View status and journal logs
systemctl --user status forgequeue.pod
journalctl --user -u forgequeue-broker -f
```

---

## 2. Health Probing & Diagnostics

### 2.1 Readiness & Liveness Probes
ForgeQueue provides a sub-millisecond health endpoint:
```bash
curl -f http://127.0.0.1:3000/health
# Returns: {"status":"healthy","service":"forgequeue","version":"0.1.0"}
```

### 2.2 Telemetry & Metrics
Metrics are exposed for Prometheus scraping:
```bash
curl http://127.0.0.1:3000/metrics
```
* **Key Metrics Monitored:**
  * `forgequeue_total_produced_messages`: Total messages successfully written to log.
  * `forgequeue_total_produced_bytes`: Physical byte throughput written to active segments.
  * `forgequeue_total_consumed_messages`: Read message count.
  * `forgequeue_total_consumed_bytes`: Zero-copy byte read volume.
  * `forgequeue_active_tcp_connections`: Currently established client sockets.

---

## 3. Backup & Disaster Recovery

### 3.1 Hot Backup Strategy
Because segments are **append-only and immutable once closed**, taking a backup does not require taking the broker offline:
1. **Inactive Segments (`*.log`, `*.idx` where base offset < active segment):**
   * These files are never modified in-place. Copy them directly using `rsync` or snapshot storage volumes:
   ```bash
   rsync -av --include="*.log" --include="*.idx" --exclude="*.lock" /var/data/forgequeue/ /backup/forgequeue/
   ```
2. **Active Segment:**
   * On crash or restore, ForgeQueue's automatic `recover_and_repair` scans active segments, truncates torn tail writes, and rebuilds missing indexes atomically.

### 3.2 Restoration Runbook
1. Stop the target ForgeQueue daemon: `systemctl stop forgequeue`
2. Restore the filesystem directory to `/var/data/forgequeue`.
3. Start ForgeQueue: `systemctl start forgequeue`
4. Inspect startup logs to verify segment validation:
   ```text
   INFO Initializing storage engine at: "/var/data/forgequeue"
   INFO Rebuilding sparse index from raw log replay: 00000000000000000000.idx
   INFO ForgeQueue TCP Data Plane listening on tcp://0.0.0.0:9092
   ```

---

## 4. Upgrade & Rollback Procedures

1. **Graceful Shutdown:**
   * Send `SIGTERM` or `Ctrl-C` to the daemon.
   * `BrokerEngine` halts accept loops, flushes all in-flight buffers to page cache (`flush`), commits consumer group offset logs, and closes socket workers cleanly.
2. **Zero-Downtime Rolling Upgrades:**
   * Upgrade follower nodes first, verifying that replicas rejoin the ISR via `ReplicaFetch`.
   * Trigger graceful failover of partition leaders, then upgrade the remaining node.
