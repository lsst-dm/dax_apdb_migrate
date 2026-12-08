"""Migration script for ApdbSqlReplica 1.1.0.

Revision ID: ApdbSqlReplica_1.1.0
Revises: ApdbSqlReplica_1.0.0
Create Date: 2026-12-08 11:01:53.456213
"""

import logging

# revision identifiers, used by Alembic.
revision = "ApdbSqlReplica_1.1.0"
down_revision = "ApdbSqlReplica_1.0.0"
branch_labels = None
depends_on = None

_LOG = logging.getLogger(__name__)


def upgrade() -> None:
    """Upgrade 'ApdbCassandraReplica' tree from 1.1.1 to 1.2.0 (ticket
    DM-57352).

    Summary of changes:
      - Replica update records of types "close_diaobject_validity" and
        "update_n_dia_sources" add "validityStartMjdTai" field to the payload.
      - That field is populated from the preceding DiaObject records.

    Note: This is a placeholder script and it is not implemented, we should not
    have any SQL APDB instances that use replication.
    """
    raise NotImplementedError("Migration is not implemented for SQL backend.")


def downgrade() -> None:
    """Undo changes applied in `upgrade`."""
    raise NotImplementedError()
