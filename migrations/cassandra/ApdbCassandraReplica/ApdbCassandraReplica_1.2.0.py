"""Migration script for ApdbCassandraReplica 1.2.0.

Revision ID: ApdbCassandraReplica_1.2.0
Revises: ApdbCassandraReplica_1.1.1
Create Date: 2026-12-07 15:27:18.037901
"""

from __future__ import annotations

import json
import logging
import uuid
from collections import Counter, defaultdict
from itertools import pairwise
from typing import Any, NamedTuple, cast

import cassandra.concurrent

from lsst.dax.apdb.cassandra.queries import Column as C  # noqa: N817
from lsst.dax.apdb.cassandra.queries import Delete, Select, Update
from lsst.dax.apdb_migrate.cassandra.context import Context

# revision identifiers, used by Alembic.
revision = "ApdbCassandraReplica_1.2.0"
down_revision = "ApdbCassandraReplica_1.1.1"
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
      - For some update records there are no matching DiaObject replica
        records (due to known consistency issues), those update records are
        dropped.
    """
    with Context(revision) as ctx:
        chunks = _get_replica_chunks(ctx)
        _LOG.info("Found %d replica chunks", len(chunks))
        if not chunks:
            return

        update_records = _read_update_records(ctx, chunks)
        diaObjectIds = {rec.update_payload["diaObjectId"] for rec in update_records}
        _LOG.info(
            "Total %d records to update with %d unique diaObjectIds", len(update_records), len(diaObjectIds)
        )
        if not update_records:
            return

        # Find latest replica chunk.
        last_chunk = max(rec.apdb_replica_chunk for rec in update_records)

        chunks_ids = [chunk.id for chunk in chunks if chunk.id < last_chunk]
        _LOG.debug("chunks to check: %s", chunks_ids)
        records_to_update, records_to_drop = _find_validity(ctx, update_records, chunks_ids)

        if not ctx.dry_run:
            _update_records(ctx, records_to_update)
            if records_to_drop:
                _drop_records(ctx, records_to_drop)


def downgrade() -> None:
    """Undo changes applied in `upgrade`."""
    with Context(down_revision) as ctx:
        chunks = _get_replica_chunks(ctx)
        _LOG.info("Found %d replica chunks", len(chunks))
        if not chunks:
            return

        update_records = _read_update_records(ctx, chunks)
        diaObjectIds = {rec.update_payload["diaObjectId"] for rec in update_records}
        _LOG.info(
            "Total %d records to update with %d unique diaObjectIds", len(update_records), len(diaObjectIds)
        )
        if not update_records:
            return

        # Drop validityStartMjdTai from all records.
        for rec in update_records:
            rec.update_payload.pop("validityStartMjdTai", None)

        if not ctx.dry_run:
            _update_records(ctx, update_records)


class ReplicaChunk(NamedTuple):
    """Single database record for a replica chunk."""

    id: int

    has_subchunks: bool

    @classmethod
    def from_row(cls, row: Any) -> ReplicaChunk:
        """Convert database row (named tuple) into UpdateRecord"""
        return cls(
            id=row.apdb_replica_chunk,
            has_subchunks=row.has_subchunks,
        )


class UpdateRecord(NamedTuple):
    """Single database record from ApdbUpdateRecordChunks table."""

    apdb_replica_chunk: int
    apdb_replica_subchunk: int
    update_time_ns: int
    update_order: int
    update_unique_id: uuid.UUID
    update_payload: dict[str, Any]

    @classmethod
    def from_row(cls, row: Any) -> UpdateRecord:
        """Convert database row (named tuple) into UpdateRecord"""
        update_payload = json.loads(cast(str, row.update_payload))
        return cls(
            apdb_replica_chunk=row.apdb_replica_chunk,
            apdb_replica_subchunk=row.apdb_replica_subchunk,
            update_time_ns=row.update_time_ns,
            update_order=row.update_order,
            update_unique_id=row.update_unique_id,
            update_payload=update_payload,
        )


def _get_replica_chunks(context: Context) -> list[ReplicaChunk]:
    """Return full list of replica chunks."""
    query = Select(context.keyspace, "ApdbReplicaChunks", ["apdb_replica_chunk", "has_subchunks"]).where(
        C("partition") == 0
    )
    result = context.query(query.render("%s"), query.parameters)
    chunks = [ReplicaChunk.from_row(row) for row in result]
    if any(not chunk.has_subchunks for chunk in chunks):
        raise RuntimeError("Replication does not use subchunks.")
    return chunks


def _read_update_records(ctx: Context, chunks: list[ReplicaChunk]) -> list[UpdateRecord]:
    """Find update recods that modify DiaObjects."""
    config = ctx.get_apdb_config()

    table_name = "ApdbUpdateRecordChunks"
    query = (
        Select(ctx.keyspace, table_name, ["*"])
        .where(C("apdb_replica_chunk") == "?")
        .where(C("apdb_replica_subchunk") == "?")
    )
    statement = query.render("%s")

    queries: list[tuple] = []
    for chunk in chunks:
        for subchunk in range(config["replica_sub_chunk_count"]):
            queries.append((statement, (chunk.id, subchunk)))

    results = cassandra.concurrent.execute_concurrent(
        ctx.session,
        queries,
        results_generator=True,
        raise_on_first_error=True,
        concurrency=100,
        execution_profile="read_named_tuples",
    )

    counts: Counter = Counter()
    records = []
    for success, result in results:
        if success:
            for row in result:
                update_record = UpdateRecord.from_row(row)
                update_type = cast(str, update_record.update_payload["update_type"])
                counts[update_type] += 1
                if update_type in ("close_diaobject_validity", "update_n_dia_sources"):
                    records.append(update_record)
        else:
            _LOG.error("_read_update_records: error returned by query: %s", result)
            raise result

    _LOG.info("_read_update_records: record counts = %s", counts)

    return records


def _find_validity(
    ctx: Context, records: list[UpdateRecord], chunks_ids: list[int]
) -> tuple[list[UpdateRecord], list[UpdateRecord]]:
    """For each record in `records` find latest records with the same
    diaObjectId in the list of of `chunks_ids` and return updated records
    with `validityStartMjdTai` set and a list of records to drop.
    """
    config = ctx.get_apdb_config()

    query = (
        Select(ctx.keyspace, "DiaObjectChunks2", ["apdb_replica_chunk", "diaObjectId", "validityStartMjdTai"])
        .where(C("apdb_replica_chunk") == "?")
        .where(C("apdb_replica_subchunk") == "?")
    )
    statement = query.render("%s")

    queries: list[tuple] = []
    for chunk_id in chunks_ids:
        for subchunk in range(config["replica_sub_chunk_count"]):
            queries.append((statement, (chunk_id, subchunk)))

    dia_object_ids = {rec.update_payload["diaObjectId"] for rec in records}

    results = cassandra.concurrent.execute_concurrent(
        ctx.session,
        queries,
        results_generator=True,
        raise_on_first_error=True,
        concurrency=100,
        execution_profile="read_named_tuples",
    )

    validityStarts: dict[int, list[tuple[int, float]]] = defaultdict(list)
    for success, result in results:
        if success:
            for row in result:
                if row.diaObjectId in dia_object_ids:
                    validityStarts[row.diaObjectId].append((row.apdb_replica_chunk, row.validityStartMjdTai))
        else:
            _LOG.error("_read_update_records: error returned by query: %s", result)
            raise result

    for pairs in validityStarts.values():
        pairs.sort()

    def _find_start(update_record_chunk: int, starts: list[tuple[int, float]]) -> tuple[int, float]:
        for (chunk1, start1), (chunk2, _) in pairwise(sorted(starts)):
            if chunk2 >= update_record_chunk:
                return chunk1, start1
        return starts[-1]

    records_to_update = []
    records_to_drop = []
    other_records = []
    for rec in records:
        diaObjectId = cast(int, rec.update_payload["diaObjectId"])
        if starts := validityStarts.get(diaObjectId):
            chunk, start = _find_start(rec.apdb_replica_chunk, starts)
            _LOG.debug(
                "diaObjectId: %d, update records chunk: %d, record chunk: %d, validity start: %f",
                diaObjectId,
                rec.apdb_replica_chunk,
                chunk,
                start,
            )
            if chunk >= rec.apdb_replica_chunk:
                _LOG.warning(
                    "no previous chunk for diaObjectId %s (update type=%s, chunk=%d)",
                    diaObjectId,
                    rec.update_payload["update_type"],
                    rec.apdb_replica_chunk,
                )
                if rec.update_payload["update_type"] == "close_diaobject_validity":
                    records_to_drop.append(rec)
                else:
                    other_records.append(rec)
            else:
                rec.update_payload["validityStartMjdTai"] = start
                records_to_update.append(rec)
        else:
            _LOG.warning(
                "diaObjectId %s is not found in DiaObject replica table (update type=%s, chunk=%d)",
                diaObjectId,
                rec.update_payload["update_type"],
                rec.apdb_replica_chunk,
            )
            if rec.update_payload["update_type"] == "close_diaobject_validity":
                records_to_drop.append(rec)
            else:
                other_records.append(rec)

    _LOG.info("found %d records to update, %d records to drop", len(records_to_update), len(records_to_drop))
    if other_records:
        raise RuntimeError("Found %d records with unknown action", len(other_records))

    return records_to_update, records_to_drop


def _update_records(ctx: Context, records_to_update: list[UpdateRecord]) -> None:
    """Update existing replica update records."""
    query = (
        Update(ctx.keyspace, "ApdbUpdateRecordChunks")
        .values(C("update_payload").update("?"))
        .where(C("apdb_replica_chunk") == "?")
        .where(C("apdb_replica_subchunk") == "?")
        .where(C("update_time_ns") == "?")
        .where(C("update_order") == "?")
        .where(C("update_unique_id") == "?")
    )
    statement = query.render("%s")

    queries = []
    for rec in records_to_update:
        update_payload = json.dumps(rec.update_payload)
        queries.append(
            (
                statement,
                (
                    update_payload,
                    rec.apdb_replica_chunk,
                    rec.apdb_replica_subchunk,
                    rec.update_time_ns,
                    rec.update_order,
                    rec.update_unique_id,
                ),
            )
        )

    _LOG.info("Executing %d update statements on existing records.", len(queries))
    results = cassandra.concurrent.execute_concurrent(
        ctx.session,
        queries,
        results_generator=True,
        raise_on_first_error=True,
        concurrency=100,
        execution_profile="write",
    )

    for success, result in results:
        if not success:
            _LOG.error("_update_records: error returned by update query: %s", result)
            raise result


def _drop_records(ctx: Context, records_to_drop: list[UpdateRecord]) -> None:
    """Drop some replica update records."""
    query = (
        Delete(ctx.keyspace, "ApdbUpdateRecordChunks")
        .where(C("apdb_replica_chunk") == "?")
        .where(C("apdb_replica_subchunk") == "?")
        .where(C("update_time_ns") == "?")
        .where(C("update_order") == "?")
        .where(C("update_unique_id") == "?")
    )
    statement = query.render("%s")

    queries = []
    for rec in records_to_drop:
        queries.append(
            (
                statement,
                (
                    rec.apdb_replica_chunk,
                    rec.apdb_replica_subchunk,
                    rec.update_time_ns,
                    rec.update_order,
                    rec.update_unique_id,
                ),
            )
        )

    _LOG.info("Executing %d delete statements on existing records.", len(queries))
    results = cassandra.concurrent.execute_concurrent(
        ctx.session,
        queries,
        results_generator=True,
        raise_on_first_error=True,
        concurrency=100,
        execution_profile="write",
    )

    for success, result in results:
        if not success:
            _LOG.error("_update_records: error returned by delete query: %s", result)
            raise result
