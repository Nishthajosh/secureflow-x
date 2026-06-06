CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

CREATE TABLE nodes (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    address TEXT NOT NULL,
    status VARCHAR(20) DEFAULT 'ALIVE',
    tokens JSONB DEFAULT '[]',
    gossip_state JSONB DEFAULT '{}',
    last_seen TIMESTAMPTZ DEFAULT NOW(),
    joined_at TIMESTAMPTZ DEFAULT NOW(),
    metadata JSONB DEFAULT '{}'
);

CREATE TABLE topics (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    name TEXT UNIQUE NOT NULL,
    partitions INT DEFAULT 3,
    replication_factor INT DEFAULT 3,
    retention_ms BIGINT DEFAULT 604800000,
    retention_bytes BIGINT,
    config JSONB DEFAULT '{}',
    created_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE partitions (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    topic_id UUID REFERENCES topics(id) ON DELETE CASCADE,
    partition_index INT NOT NULL,
    leader_node_id UUID,
    replica_nodes JSONB DEFAULT '[]',
    log_start_offset BIGINT DEFAULT 0,
    log_end_offset BIGINT DEFAULT 0,
    size_bytes BIGINT DEFAULT 0
);

CREATE TABLE consumer_groups (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    name TEXT UNIQUE NOT NULL,
    status VARCHAR(20) DEFAULT 'STABLE',
    members JSONB DEFAULT '[]',
    created_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE consumer_offsets (
    group_id UUID REFERENCES consumer_groups(id) ON DELETE CASCADE,
    partition_id UUID REFERENCES partitions(id) ON DELETE CASCADE,
    committed_offset BIGINT DEFAULT 0,
    metadata TEXT,
    updated_at TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY(group_id, partition_id)
);

CREATE TABLE privacy_policies (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    name TEXT NOT NULL,
    data_classification VARCHAR(20) DEFAULT 'INTERNAL',
    retention_ttl_seconds BIGINT DEFAULT 2592000,
    requires_consent BOOLEAN DEFAULT FALSE,
    masking_strategy VARCHAR(20) DEFAULT 'REDACT',
    pii_fields JSONB DEFAULT '[]',
    created_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE consent_records (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    subject_id TEXT NOT NULL,
    data_category TEXT NOT NULL,
    granted BOOLEAN DEFAULT FALSE,
    granted_at TIMESTAMPTZ,
    expires_at TIMESTAMPTZ,
    revoked_at TIMESTAMPTZ,
    metadata JSONB DEFAULT '{}'
);

CREATE TABLE audit_log (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    event_type TEXT NOT NULL,
    subject_id TEXT,
    resource_type TEXT,
    resource_id TEXT,
    action TEXT,
    outcome TEXT,
    privacy_policy_id UUID,
    masked_fields JSONB DEFAULT '[]',
    ip_address TEXT,
    user_agent TEXT,
    occurred_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX audit_log_subject_id_idx ON audit_log(subject_id);
CREATE INDEX audit_log_occurred_at_idx ON audit_log(occurred_at);

CREATE TABLE replication_log (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    event_id TEXT,
    source_node_id UUID,
    target_node_id UUID,
    status VARCHAR(20) DEFAULT 'PENDING',
    attempts INT DEFAULT 0,
    replicated_at TIMESTAMPTZ
);

CREATE TABLE sstable_metadata (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    node_id UUID,
    level INT NOT NULL,
    file_path TEXT NOT NULL,
    min_key TEXT,
    max_key TEXT,
    entry_count BIGINT DEFAULT 0,
    size_bytes BIGINT DEFAULT 0,
    bloom_filter_bytes INT DEFAULT 0,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    compacted_at TIMESTAMPTZ
);
