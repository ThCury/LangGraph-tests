"""Cassandra persistence adapters.

The package deliberately exposes no driver-specific objects.  Application code can
depend on the repositories while tests replace the small ``CassandraSession``
protocol with a fake.
"""

from .config import CassandraSettings
from .session import CassandraSession, create_session

__all__ = ["CassandraSession", "CassandraSettings", "create_session"]
