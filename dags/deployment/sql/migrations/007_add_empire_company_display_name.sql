ALTER TABLE
    {{ catalog }}.{{ control_schema }}.empire_companies
ADD COLUMN IF NOT EXISTS
    display_name VARCHAR;