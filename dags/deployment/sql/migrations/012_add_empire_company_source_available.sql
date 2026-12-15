ALTER TABLE
    {{ catalog }}.{{ control_schema }}.empire_companies
ADD COLUMN IF NOT EXISTS
    source_available BOOLEAN;