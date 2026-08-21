import pytest

from app.infrastructure.cassandra.config import CassandraSettings

pytestmark = pytest.mark.integration


def test_partition_configuration_has_safe_defaults() -> None:
    settings = CassandraSettings()
    assert settings.keyspace == "agent_platform"
    assert settings.local_datacenter == "datacenter1"


@pytest.mark.parametrize("keyspace", ["Bad-Name", "drop keyspace", "1invalid"])
def test_unsafe_keyspace_is_rejected(keyspace: str) -> None:
    with pytest.raises(ValueError):
        CassandraSettings(keyspace=keyspace)
