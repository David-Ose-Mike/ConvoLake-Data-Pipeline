CREATE TABLE IF NOT EXISTS email_threads (
    record_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    subject TEXT NOT NULL,
    sender TEXT NOT NULL,
    receiver TEXT NOT NULL,
    timestamp TIMESTAMPTZ NOT NULL,
    message_body TEXT NOT NULL,
    thread_id TEXT NOT NULL,
    email_types TEXT NOT NULL,
    email_status TEXT NOT NULL,
    email_criticality TEXT NOT NULL,
    product_types TEXT NOT NULL,
    agent_effectivity TEXT NOT NULL,
    agent_efficiency TEXT NOT NULL,
    customer_satisfaction DOUBLE PRECISION NOT NULL
);