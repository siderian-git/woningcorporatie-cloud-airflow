ALTER TABLE
    {{ catalog }}.{{ control_schema }}.empire_companies
ADD COLUMN IF NOT EXISTS
    source_modified_at TIMESTAMP(6) WITH TIME ZONE;