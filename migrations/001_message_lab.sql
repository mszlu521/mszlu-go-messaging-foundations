CREATE TABLE IF NOT EXISTS refund_requests (
    request_id CHAR(36) PRIMARY KEY,
    idempotency_key VARCHAR(120) NOT NULL UNIQUE,
    customer_ref VARCHAR(80) NOT NULL,
    amount_cents BIGINT NOT NULL CHECK (amount_cents > 0),
    reason VARCHAR(500) NOT NULL,
    state ENUM('pending', 'approved', 'rejected') NOT NULL DEFAULT 'pending',
    result_note VARCHAR(500) NOT NULL DEFAULT '',
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
        ON UPDATE CURRENT_TIMESTAMP(6)
);

CREATE TABLE IF NOT EXISTS async_jobs (
    job_id CHAR(36) PRIMARY KEY,
    request_id CHAR(36) NOT NULL UNIQUE,
    state ENUM('queued', 'running', 'done', 'dead') NOT NULL DEFAULT 'queued',
    attempts INT NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    max_attempts INT NOT NULL DEFAULT 5 CHECK (max_attempts > 0),
    available_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    lease_owner VARCHAR(100) NOT NULL DEFAULT '',
    lease_until DATETIME(6) NULL,
    last_error VARCHAR(1000) NOT NULL DEFAULT '',
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
        ON UPDATE CURRENT_TIMESTAMP(6),
    CONSTRAINT async_jobs_request_fk FOREIGN KEY (request_id)
        REFERENCES refund_requests (request_id),
    INDEX async_jobs_ready_idx (state, available_at, created_at),
    INDEX async_jobs_lease_idx (state, lease_until)
);

CREATE TABLE IF NOT EXISTS queue_capacity (
    queue_name VARCHAR(80) PRIMARY KEY,
    active_jobs INT NOT NULL DEFAULT 0 CHECK (active_jobs >= 0),
    max_pending INT NOT NULL CHECK (max_pending > 0)
);

INSERT IGNORE INTO queue_capacity(queue_name,active_jobs,max_pending)
VALUES ('refund-review',0,100);

CREATE TABLE IF NOT EXISTS outbox_events (
    event_id CHAR(36) PRIMARY KEY,
    aggregate_id CHAR(36) NOT NULL,
    event_type VARCHAR(100) NOT NULL,
    payload JSON NOT NULL,
    state ENUM('pending', 'sending', 'published') NOT NULL DEFAULT 'pending',
    attempts INT NOT NULL DEFAULT 0,
    available_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    lease_owner VARCHAR(100) NOT NULL DEFAULT '',
    lease_until DATETIME(6) NULL,
    published_at DATETIME(6) NULL,
    last_error VARCHAR(1000) NOT NULL DEFAULT '',
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    INDEX outbox_ready_idx (state, available_at, created_at),
    INDEX outbox_lease_idx (state, lease_until)
);

CREATE TABLE IF NOT EXISTS consumer_inbox (
    consumer_name VARCHAR(100) NOT NULL,
    event_id CHAR(36) NOT NULL,
    processed_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (consumer_name, event_id)
);

CREATE TABLE IF NOT EXISTS notification_results (
    event_id CHAR(36) PRIMARY KEY,
    request_id CHAR(36) NOT NULL,
    outcome VARCHAR(40) NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    CONSTRAINT notification_request_fk FOREIGN KEY (request_id)
        REFERENCES refund_requests (request_id)
);
