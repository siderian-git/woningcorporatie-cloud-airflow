CREATE TABLE IF NOT EXISTS {{ catalog }}.{{ control_schema }}.empire_ingestion_config (
    company_id VARCHAR NOT NULL,
    publisher VARCHAR NOT NULL,
    api_group VARCHAR NOT NULL,
    api_version VARCHAR NOT NULL,
    entity_set_name VARCHAR NOT NULL,
    enabled BOOLEAN NOT NULL,
    load_type VARCHAR NOT NULL,
    watermark_column VARCHAR,
    watermark_overlap_seconds INTEGER,
    page_size INTEGER,
    batch_size INTEGER,
    reconciliation_enabled BOOLEAN,
    updated_at TIMESTAMP(6) WITH TIME ZONE
)
WITH (
    format = 'PARQUET'
);