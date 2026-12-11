CREATE TABLE IF NOT EXISTS {{ catalog }}.{{ control_schema }}.ingestion_runs (
    run_id VARCHAR NOT NULL,
    source_system VARCHAR NOT NULL,
    connection_id VARCHAR NOT NULL,
    tenant VARCHAR,
    company_id VARCHAR,
    publisher VARCHAR,
    api_group VARCHAR,
    api_version VARCHAR,
    entity_set_name VARCHAR NOT NULL,
    load_type VARCHAR,
    status VARCHAR,
    started_at TIMESTAMP(6) WITH TIME ZONE,
    finished_at TIMESTAMP(6) WITH TIME ZONE,
    rows_extracted BIGINT,
    rows_written BIGINT,
    bytes_processed BIGINT,
    api_requests BIGINT,
    watermark_from TIMESTAMP(6) WITH TIME ZONE,
    watermark_to TIMESTAMP(6) WITH TIME ZONE,
    error_message VARCHAR
)
WITH (
    format = 'PARQUET'
);