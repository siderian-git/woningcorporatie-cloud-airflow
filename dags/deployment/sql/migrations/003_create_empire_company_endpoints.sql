CREATE TABLE IF NOT EXISTS {{ catalog }}.{{ control_schema }}.empire_company_endpoints (
    company_id VARCHAR NOT NULL,
    publisher VARCHAR NOT NULL,
    api_group VARCHAR NOT NULL,
    api_version VARCHAR NOT NULL,
    enabled BOOLEAN NOT NULL,
    default_page_size INTEGER,
    default_batch_size INTEGER,
    updated_at TIMESTAMP(6) WITH TIME ZONE
)
WITH (
    format = 'PARQUET'
);