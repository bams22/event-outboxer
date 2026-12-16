-- Container init script for OutboxFlywayDedicatedConnectionIT: a separate DDL role the outbox
-- Flyway instance logs in as, distinct from the application role the engine runs under.
DO 'BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = ''migrator'') THEN
        CREATE ROLE migrator LOGIN PASSWORD ''migrator'';
    END IF;
END';
GRANT CREATE ON DATABASE outboxer TO migrator;
