CREATE TABLE catalog (
    slot INTEGER PRIMARY KEY CHECK (slot = 1),
    catalog_id VARCHAR(36) NOT NULL,
    schema_version INTEGER NOT NULL,
    last_cluster_id BIGINT NOT NULL CHECK (last_cluster_id BETWEEN 0 AND 4294967295)
);

CREATE TABLE machines (
    machine_id VARCHAR(36) PRIMARY KEY,
    host VARCHAR(15) NOT NULL UNIQUE,
    pctl_port INTEGER CHECK (pctl_port BETWEEN 1024 AND 65535),
    prepared_ms BIGINT NOT NULL
);

CREATE TABLE packages (
    sha256 VARCHAR(64) PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    version VARCHAR(128) NOT NULL,
    management_api INTEGER NOT NULL
);

CREATE TABLE templates (
    name VARCHAR(48) COLLATE binary_name PRIMARY KEY,
    roles_json TEXT NOT NULL,
    flags_json TEXT NOT NULL
);

CREATE TABLE clusters (
    deployment_id VARCHAR(36) PRIMARY KEY,
    cluster_id BIGINT NOT NULL UNIQUE CHECK (cluster_id BETWEEN 1 AND 4294967295),
    name VARCHAR(48) COLLATE binary_name NOT NULL UNIQUE,
    revision BIGINT NOT NULL CHECK (revision > 0),
    last_event_id BIGINT NOT NULL DEFAULT 0 CHECK (last_event_id >= 0),
    events_from_ms BIGINT NOT NULL DEFAULT 0 CHECK (events_from_ms >= 0),
    observed_json TEXT NOT NULL,
    created_ms BIGINT NOT NULL,
    phase VARCHAR(16) NOT NULL CHECK (phase IN ('draft', 'pinned', 'installed', 'deleting')),
    tracing INTEGER NOT NULL CHECK (tracing IN (0, 1)),
    package_sha256 VARCHAR(64),
    pinned_version VARCHAR(128),
    management_api INTEGER,
    template_flags_json TEXT NOT NULL,
    flags_json TEXT NOT NULL,
    FOREIGN KEY (package_sha256) REFERENCES packages(sha256)
);

CREATE TABLE cluster_machines (
    deployment_id VARCHAR(36) NOT NULL,
    machine_id VARCHAR(36) NOT NULL,
    ordinal INTEGER NOT NULL CHECK (ordinal >= 0),
    PRIMARY KEY (deployment_id, machine_id),
    UNIQUE (deployment_id, ordinal),
    FOREIGN KEY (deployment_id) REFERENCES clusters(deployment_id) ON DELETE CASCADE,
    FOREIGN KEY (machine_id) REFERENCES machines(machine_id)
);

CREATE TABLE instances (
    deployment_id VARCHAR(36) NOT NULL,
    instance_id VARCHAR(48) NOT NULL,
    ordinal INTEGER NOT NULL CHECK (ordinal >= 0),
    role_name VARCHAR(8) NOT NULL CHECK (role_name IN ('yama', 'asura', 'oni')),
    machine_id VARCHAR(36) NOT NULL,
    port INTEGER NOT NULL CHECK (port BETWEEN 1024 AND 65535),
    overrides_json TEXT NOT NULL,
    PRIMARY KEY (deployment_id, instance_id),
    UNIQUE (deployment_id, ordinal),
    UNIQUE (machine_id, port),
    FOREIGN KEY (deployment_id, machine_id)
        REFERENCES cluster_machines(deployment_id, machine_id) ON DELETE CASCADE
);

CREATE TABLE operations (
    operation_id VARCHAR(36) PRIMARY KEY,
    deployment_id VARCHAR(36) NOT NULL,
    revision BIGINT NOT NULL,
    action VARCHAR(16) NOT NULL,
    instance_id VARCHAR(48),
    status VARCHAR(16) NOT NULL CHECK (status IN ('running', 'succeeded', 'failed', 'interrupted')),
    started_ms BIGINT NOT NULL,
    finished_ms BIGINT,
    error_code VARCHAR(64),
    error TEXT,
    output_tail TEXT,
    UNIQUE (deployment_id, operation_id),
    FOREIGN KEY (deployment_id) REFERENCES clusters(deployment_id) ON DELETE CASCADE
);

CREATE INDEX operations_history ON operations (deployment_id, started_ms, operation_id);
CREATE INDEX operations_state ON operations (deployment_id, status);

CREATE TABLE operation_steps (
    operation_id VARCHAR(36) NOT NULL,
    step_no INTEGER NOT NULL CHECK (step_no > 0),
    kind VARCHAR(32) NOT NULL,
    instance_id VARCHAR(48),
    status VARCHAR(16) NOT NULL CHECK (status IN ('running', 'succeeded', 'failed', 'interrupted')),
    started_ms BIGINT NOT NULL,
    finished_ms BIGINT,
    error TEXT,
    PRIMARY KEY (operation_id, step_no),
    FOREIGN KEY (operation_id) REFERENCES operations(operation_id) ON DELETE CASCADE
);

CREATE TABLE events (
    deployment_id VARCHAR(36) NOT NULL,
    event_id BIGINT NOT NULL CHECK (event_id > 0),
    received_ms BIGINT NOT NULL,
    time_ms BIGINT NOT NULL,
    level VARCHAR(16) NOT NULL CHECK (level IN ('info', 'success', 'warning', 'error')),
    kind VARCHAR(128) NOT NULL,
    source VARCHAR(64) NOT NULL,
    instance_id VARCHAR(48),
    object VARCHAR(255),
    operation_id VARCHAR(36),
    trace_id VARCHAR(32),
    span_id VARCHAR(16),
    attributes_json TEXT NOT NULL,
    error TEXT,
    PRIMARY KEY (deployment_id, event_id),
    FOREIGN KEY (deployment_id) REFERENCES clusters(deployment_id) ON DELETE CASCADE,
    FOREIGN KEY (deployment_id, operation_id)
        REFERENCES operations(deployment_id, operation_id) ON DELETE CASCADE
);

CREATE INDEX events_received ON events (deployment_id, received_ms, event_id);
