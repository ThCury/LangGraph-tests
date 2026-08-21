-- NetworkTopologyStrategy is used in development and production. The local datacenter
-- name and replication factor are rendered from validated environment settings.
CREATE KEYSPACE IF NOT EXISTS {{keyspace}}
WITH replication = {'class': 'NetworkTopologyStrategy', '{{local_datacenter}}': {{replication_factor}}}
AND durable_writes = true;

CREATE TABLE IF NOT EXISTS {{keyspace}}.schema_migrations (
    version int PRIMARY KEY,
    filename text,
    checksum text,
    applied_at timestamp
);
