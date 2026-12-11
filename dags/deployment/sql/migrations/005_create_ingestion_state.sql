CREATE TABLE IF NOT EXISTS {{ catalog }}.{{ control_schema }}.ingestion_state (
    source_system VARCHAR NOT NULL,
    connection_id VARCHAR NOT NULL,
    tenant VARCHAR,
    company_id VARCHAR,
    publisher VARCHAR,
    api_group VARCHAR,
    api_version VARCHAR,
    entity_set_name VARCHAR NOT NULL,
    watermark_column VARCHAR,
    last_successful_watermark TIMESTAMP(6) WITH TIME ZONE,
    last_successful_run_id VARCHAR,
    last_successful_run_at TIMESTAMP(6) WITH TIME ZONE,
    last_rows_processed BIGINT,
    schema_hash VARCHAR,
    updated_at TIMESTAMP(6) WITH TIME ZONE
)
WITH (
    format = 'PARQUET'
);