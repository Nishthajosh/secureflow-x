# SecureFlow-X

SecureFlow-X is a distributed event platform with an LSM storage engine, gossip-based cluster membership, quorum replication, Kafka-like streaming, privacy controls, Prometheus metrics, and Grafana dashboards.

## Architecture Overview

```text
                         +-------------------+
                         |      Grafana      |
                         |   http://:3002    |
                         +---------+---------+
                                   |
                         +---------v---------+
                         |    Prometheus     |
                         |   http://:9090    |
                         +----+--------+-----+
                              |        |
               +--------------+--------+--------------+
               |              |        |              |
      +--------v-------+ +----v-----+  |   +---------v-------+
      | secureflow-1   | | Postgres |  |   | secureflow-2    |
      | :8080 / :9090  | |  :5432   |  |   | :8091 / :9091   |
      +--------+-------+ +----------+  |   +---------+-------+
               |                        |             |
               |            +-----------v----+        |
               |            |     Redis      |        |
               |            |     :6379      |        |
               |            +----------------+        |
      +--------v-------+                              |
      | secureflow-3   |<-----------------------------+
      | :8092 / :9092  |
      +--------+-------+
               |
      +--------v-------+
      |   Frontend     |
      |   http://:3001 |
      +----------------+
```

## Native Run

### Prerequisites
- Go toolchain
- Node.js 22+
- PostgreSQL 16
- Redis 7

### Backend
```bash
export PATH=/home/oclaw/.copenclaw/go-toolchain/go/bin:$PATH
cd backend
/home/oclaw/.copenclaw/go-toolchain/go/bin/go build -o ../secureflow-server ./cmd/server/
DATABASE_URL="postgres://cloudfs:cloudfspassword@127.0.0.1:5432/secureflow?sslmode=disable" REDIS_URL="redis://127.0.0.1:6379" PORT=8080 GRPC_PORT=9090 NODE_ID=node-1 NODE_ADDRESS=127.0.0.1:8080 /home/oclaw/.copenclaw/SecureFlow-X/secureflow-server
```

### Multi-node native cluster
```bash
DATABASE_URL="postgres://cloudfs:cloudfspassword@127.0.0.1:5432/secureflow?sslmode=disable" REDIS_URL="redis://127.0.0.1:6379" PORT=8091 GRPC_PORT=9091 NODE_ID=node-2 NODE_ADDRESS=127.0.0.1:8091 LSM_DATA_DIR=./data/node2/lsm LSM_WAL_DIR=./data/node2/wal SEED_NODES=127.0.0.1:8080 nohup ../secureflow-server > ../sfx-node2.log 2>&1 &

DATABASE_URL="postgres://cloudfs:cloudfspassword@127.0.0.1:5432/secureflow?sslmode=disable" REDIS_URL="redis://127.0.0.1:6379" PORT=8092 GRPC_PORT=9092 NODE_ID=node-3 NODE_ADDRESS=127.0.0.1:8092 LSM_DATA_DIR=./data/node3/lsm LSM_WAL_DIR=./data/node3/wal SEED_NODES=127.0.0.1:8080 nohup ../secureflow-server > ../sfx-node3.log 2>&1 &
```

### Frontend
```bash
cd frontend
npm install
npm run dev -- --hostname 0.0.0.0 --port 3001
```

## Docker Compose
```bash
docker compose up --build
```

Services:
- Frontend: http://127.0.0.1:3001
- Node 1 API: http://127.0.0.1:8080
- Node 2 API: http://127.0.0.1:8091
- Node 3 API: http://127.0.0.1:8092
- Prometheus: http://127.0.0.1:9090
- Grafana: http://127.0.0.1:3002

## Grafana Dashboards
- Cluster: SecureFlow-X Cluster
- LSM storage: SecureFlow-X LSM Storage
- Streaming: SecureFlow-X Streaming
- Privacy: SecureFlow-X Privacy

Grafana loads dashboards from `grafana/dashboards/` and provisioning from `grafana/provisioning/`.

## Distributed Systems Concepts
- LSM tree: writes land in the MemTable and WAL before flushing into immutable SSTables.
- WAL: crash recovery log replayed during engine startup.
- SSTable: sorted immutable on-disk table with block index and footer metadata.
- Bloom filter: probabilistic key pre-check to avoid unnecessary SSTable reads.
- Gossip: peer-to-peer membership exchange used to disseminate node heartbeats.
- Phi detector: accrual failure detector translating heartbeat delays into suspicion scores.
- Quorum: read/write coordination requiring ONE, QUORUM, or ALL acknowledgements.
- Consistent hashing: token ring used to map keys onto nodes with virtual nodes.

## API Quick Reference

| Area | Endpoint | Purpose |
|---|---|---|
| Cluster | `GET /api/v1/cluster/nodes` | List cluster nodes |
| Cluster | `GET /api/v1/cluster/ring` | Show token ranges |
| Cluster | `GET /api/v1/cluster/gossip` | Show gossip round, peers, rumors, phi scores |
| Cluster | `GET /api/v1/cluster/health` | Cluster health summary |
| Cluster | `POST /api/v1/cluster/nodes` | Register a peer |
| Topics | `POST /api/v1/topics` | Create topic |
| Topics | `GET /api/v1/topics` | List topics |
| Topics | `POST /api/v1/topics/:name/produce` | Produce records |
| Topics | `GET /api/v1/topics/:name/consume` | Consume records |
| Storage | `POST /api/v1/storage/events` | Store key/value event |
| Storage | `GET /api/v1/storage/events/:key` | Fetch stored event |
| Storage | `DELETE /api/v1/storage/events/:key` | Delete stored event |
| Privacy | `GET /api/v1/privacy/policies` | List privacy policies |
| Privacy | `POST /api/v1/privacy/policies` | Create privacy policy |
| Privacy | `POST /api/v1/privacy/scan` | Scan payload for PII |
| Privacy | `POST /api/v1/privacy/mask` | Mask selected payload fields |
| Privacy | `POST /api/v1/privacy/consent` | Grant or revoke consent |
| Privacy | `GET /api/v1/privacy/consent/:subject_id` | List subject consent records |
| Privacy | `POST /api/v1/privacy/erase/:subject_id` | Process erasure request |
| Replication | `GET /api/v1/replication/status` | Replication state |
| Replication | `POST /api/v1/replication/repair` | Trigger anti-entropy repair |

## Testing

### Backend build and unit tests
```bash
export PATH=/home/oclaw/.copenclaw/go-toolchain/go/bin:$PATH
cd backend
/home/oclaw/.copenclaw/go-toolchain/go/bin/go build ./...
/home/oclaw/.copenclaw/go-toolchain/go/bin/go test ./... -count=1 -timeout 120s
```

### Integration tests
```bash
python3 tests/integration_test.py
```

### Manual verification
```bash
python3 -c "import urllib.request,json; r=urllib.request.urlopen('http://127.0.0.1:8080/api/v1/cluster/gossip',timeout=3); print(json.dumps(json.loads(r.read()), indent=2))"
python3 -c "import urllib.request,json; r=urllib.request.urlopen('http://127.0.0.1:8080/api/v1/privacy/policies',timeout=3); print(json.loads(r.read()))"
```
