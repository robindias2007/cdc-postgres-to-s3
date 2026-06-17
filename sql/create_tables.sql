-- Source database schema for CDC replication

CREATE TABLE policies (
    policy_id VARCHAR(20) PRIMARY KEY,
    customer_name VARCHAR(100),
    policy_type VARCHAR(50),
    start_date DATE,
    end_date DATE,
    premium DECIMAL(10,2),
    region VARCHAR(50),
    status VARCHAR(20),
    updated_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE claims (
    claim_id VARCHAR(20) PRIMARY KEY,
    policy_id VARCHAR(20) REFERENCES policies(policy_id),
    claim_date DATE,
    incident_date DATE,
    claim_amount DECIMAL(10,2),
    claim_type VARCHAR(50),
    status VARCHAR(20),
    description TEXT,
    updated_at TIMESTAMP DEFAULT NOW()
);

-- Enable logical replication (run as superuser)
-- ALTER SYSTEM SET wal_level = logical;
-- SELECT pg_reload_conf();
