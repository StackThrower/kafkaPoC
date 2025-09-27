-- SQL schema for kafka-poc
CREATE TABLE IF NOT EXISTS records (
    id UUID PRIMARY KEY,
    name VARCHAR(200) NOT NULL,
    email VARCHAR(200) NOT NULL,
    amount NUMERIC(19,4) NOT NULL,
    created_at TIMESTAMP NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_records_email ON records (email);

