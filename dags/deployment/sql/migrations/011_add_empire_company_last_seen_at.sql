ALTER TABLE
    {{ catalog }}.{{ control_schema }}.empire_companies
ADD COLUMN IF NOT EXISTS
    last_seen_at TIMESTAMP(6) WITH TIME ZONE;