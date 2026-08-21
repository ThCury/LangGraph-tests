# Cassandra migrations

Files are applied lexicographically and recorded in `schema_migrations`. Applied files are
immutable: changing their SHA-256 checksum makes the migrator fail. Identifiers are rendered only
from the validated `CassandraSettings.keyspace`; values continue to use driver parameters.

The Docker defaults use `NetworkTopologyStrategy` for `datacenter1`. Event, attempt and checkpoint
TTL is supplied by repositories per write (`USING TTL`) so retention can differ by data type; zero
means no expiration. Configuration versions and run snapshots never receive an automatic TTL.

The shared driver profile defaults to `LOCAL_QUORUM` for application reads/writes and
`LOCAL_SERIAL` for LWT operations. Both can be selected explicitly through
`CASSANDRA_CONSISTENCY` and `CASSANDRA_SERIAL_CONSISTENCY`; production should retain quorum for the
audit trail.
