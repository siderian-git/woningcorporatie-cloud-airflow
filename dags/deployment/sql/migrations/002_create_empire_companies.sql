CREATE TABLE IF NOT EXISTS {{ catalog }}.{{ control_schema }}.empire_companies (
    company_id VARCHAR NOT NULL,
    company_name VARCHAR NOT NULL,
    tenant VARCHAR NOT NULL,
    connection_id VARCHAR NOT NULL,
    enabled BOOLEAN NOT NULL,
    created_at TIMESTAMP(6) WITH TIME ZONE,
    updated_at TIMESTAMP(6) WITH TIME ZONE
)
WITH (
    format = 'PARQUET'
);