# SecureFlow-X

A production-grade distributed event storage system with LSM storage engine, consistent hashing, gossip protocol, Kafka-like streaming, and privacy-first design.

## Features

- **LSM Storage Engine**: WAL, MemTable, SSTable, Bloom filters, compaction
- **Distributed Cluster**: Consistent hashing ring, gossip protocol, phi accrual failure detection
- **Kafka-like Streaming**: Topics, partitions, producers, consumers, consumer groups
- **Privacy Engine**: PII detection, data masking, consent management, audit logging
- **Quorum Replication**: Configurable consistency levels (ONE, QUORUM, ALL)
- **Observability**: Prometheus metrics, structured logging

## Architecture

- Backend: Go 1.21+
- Frontend: Next.js 15
- Database: PostgreSQL 16
- Cache: Redis 7
- Metrics: Prometheus + Grafana

## Quick Start

### Prerequisites

- Go 1.21+
- Node.js 22+
- PostgreSQL 16
- Redis 7

### Build

```bash
cd backend
make build
```

### Run

```bash
cd backend
./secureflow-server
```

Server runs on:
- HTTP API: http://localhost:8080
- gRPC: localhost:9090
- Metrics: http://localhost:8080/metrics

### Frontend

```bash
cd frontend
npm install
npm run dev
```

Frontend runs on http://localhost:3000

## API Endpoints

### Cluster
- `GET /api/v1/cluster/nodes` - List nodes
- `GET /api/v1/cluster/ring` - Hash ring topology
- `GET /api/v1/cluster/gossip` - Gossip state
- `POST /api/v1/cluster/nodes` - Register node
- `DELETE /api/v1/cluster/nodes/:id` - Decommission node

### Streaming
- `POST /api/v1/topics` - Create topic
- `GET /api/v1/topics` - List topics
- `POST /api/v1/topics/:name/produce` - Produce events
- `GET /api/v1/topics/:name/consume` - Consume events

### Privacy
- `POST /api/v1/privacy/scan` - Scan for PII
- `POST /api/v1/privacy/consent` - Record consent
- `POST /api/v1/privacy/erase/:subject_id` - Right to erasure

## Configuration

Edit `config.yaml`:

```yaml
server:
  http_port: 8080
  grpc_port: 9090
  node_id: "node-1"

cluster:
  virtual_nodes: 150
  replication_factor: 3
  gossip_interval_ms: 1000
  suspect_phi: 8.0
  dead_phi: 12.0
```

## License

MIT
