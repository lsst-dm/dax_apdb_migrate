"""Migration script for ApdbCassandra 1.4.0.

Revision ID: ApdbCassandra_1.4.0
Revises: ApdbCassandra_1.3.0
Create Date: 2026-12-23 15:04:53.531970
"""

import logging

from lsst.dax.apdb_migrate.cassandra.context import Context

# revision identifiers, used by Alembic.
revision = "ApdbCassandra_1.4.0"
down_revision = "ApdbCassandra_1.3.0"
branch_labels = None
depends_on = None

_LOG = logging.getLogger(__name__)


def upgrade() -> None:
    """Upgrade 'ApdbCassandra' tree from 1.3.0 to 1.4.0 (ticket DM-57520).

    Summary of changes:
      - Drop DiaSourceToPartition table.
    """
    with Context(revision) as ctx:
        table = "DiaSourceToPartition"
        _LOG.info("Dropping table %s.%s", ctx.keyspace, table)
        query = f'DROP TABLE "{ctx.keyspace}"."{table}"'
        ctx.update(query)


def downgrade() -> None:
    """Do not recreate that table."""
    raise NotImplementedError()
