-- Only for an existing database of the Spring Boot PostgreSQL example.
-- Run manually before starting the updated example. This covers the orders table.
UPDATE public.flyway_schema_history
SET checksum = -849678870
WHERE success
  AND type = 'SQL'
  AND version = '001'
  AND script = 'V001__orders.sql'
  AND checksum = 1351974792;
