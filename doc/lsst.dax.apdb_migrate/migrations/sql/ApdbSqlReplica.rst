######################################
Migrations for ``ApdbSqlReplica`` tree
######################################

Initial version for this tree is 1.0.0.

Upgrade from 1.0.0 to 1.1.0
===========================

Migration script: `ApdbSqlReplica_1.1.0.py <https://github.com/lsst-dm/dax_apdb_migrate/blob/main/migrations/sql/ApdbSqlReplica/ApdbSqlReplica_1.1.0.py>`_

Version ``1.1.0`` adds a ``validityStartMjdTai`` field to a payload structure for some record types in ``ApdbUpdateRecordChunks`` table.
The migration script is a placeholder, we should not have any SQL APDB instances that use replication. 
