# This file is part of dax_apdb_migrate.
#
# Developed for the LSST Data Management System.
# This product includes software developed by the LSST Project
# (http://www.lsst.org).
# See the COPYRIGHT file at the top-level directory of this distribution
# for details of code ownership.
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program.  If not, see <http://www.gnu.org/licenses/>.

from __future__ import annotations

__all__ = ("Context",)

import json
import logging
from collections.abc import Generator, Iterable, Mapping, Sequence
from contextlib import ExitStack
from typing import TYPE_CHECKING, Any, Literal

import alembic
from cassandra.cluster import EXEC_PROFILE_DEFAULT

from .. import revision
from .apdb_metadata import ApdbMetadata
from .config import ApdbMigConfigCassandra
from .schema import Schema

if TYPE_CHECKING:
    import cassandra.query
    from cassandra.cluster import Session

_NOT_SET = object()

_LOG = logging.getLogger(__name__)


class DryRunSession:
    """A replacement for Cassandra session that prints queries instead of
    executing them.

    Parameters
    ----------
    session_for_prepare : `cassandra.cluster.Session`
        Session used to prepare statements.
    """

    def __init__(self, session_for_prepare: Session):
        self.session_for_prepare = session_for_prepare

    def execute(self, query: Any, parameters: Any | None = None, timeout: Any = object()) -> Any:
        _LOG.info("Query: '%s', parameters: %s", query, parameters)

    def execute_concurrent(
        self,
        statements_and_parameters: list[tuple[str | cassandra.query.Statement, tuple]],
        concurrency: int = 100,
        raise_on_first_error: bool = True,
        results_generator: bool = False,
        execution_profile: Any = EXEC_PROFILE_DEFAULT,
    ) -> Generator[tuple[bool, Any]]:
        _LOG.info("Executing %d concurrent queries.", len(statements_and_parameters))
        if statements_and_parameters:
            _LOG.info(
                " - First query: '%s', parameters: %s",
                statements_and_parameters[0][0],
                statements_and_parameters[0][1],
            )
        yield True, []

    def prepare(self, query: str) -> Any:
        return self.session_for_prepare.prepare(query)


class Context:
    """Provides access to commonly-needed objects derived from the alembic
    migration context.

    Parameters
    ----------
    revision_or_tree : `str`
        This can be either full revision string, if ``version`` is not
        specified, or revision tree name otherwise. If ``version`` is not given
        then tree name and version are extracted from the revision.
    version_str : `str`, optional
        Version, must be specified if packed revision name cannot be unpacked.

    Notes
    -----
    query_session : `cassandra.cluster.Session`
        Cassandra database connection used for SELECT queries.
    update_session : `cassandra.cluster.Session`
        Cassandra database connection used for modifying queries.
    db : `Database`
        Database interface.
    config : `ApdbMigConfigCassandra`
        Migration configuration.
    """

    metadataConfigKey = "config:apdb-cassandra.json"

    def __init__(self, revision_or_tree: str, version_str: str | None = None):
        # First make sure that revision string looks reasonable.
        if version_str:
            self._tree = revision_or_tree
            self._version = version_str
        else:
            unpacked_tree, unpacked_version = revision.unpack_revision(revision_or_tree)
            if unpacked_tree is None or unpacked_version is None:
                raise ValueError(f"Unsupported format of the revision string: {revision_or_tree}")
            self._version = unpacked_version
            self._tree = unpacked_tree

        config = alembic.context.config
        assert isinstance(config, ApdbMigConfigCassandra), "Expecting ApdbMigConfigCassandra"
        self.config = config

        # Alembic migration context for the DB being migrated.
        self.mig_context = alembic.context.get_context()
        self._query_session: Session | None = None
        self._update_session: Session | DryRunSession | None = None
        assert config.db is not None
        self.db = config.db
        self._stack = ExitStack()

    def __enter__(self) -> Context:
        session = self._stack.enter_context(self.db.make_session())
        self._query_session = session
        self._update_session = session
        if self.dry_run:
            # Use query-printing session instead of a real one.
            self._update_session = DryRunSession(session)
        else:
            self._update_session = session
        return self

    def __exit__(self, exc_type: type | None, exc_value: Any, traceback: Any) -> Literal[False]:
        # If it ran to completion store new version number.
        assert self._query_session is not None
        if exc_type is None:
            self.update_tree_version(self._tree, self._version)
        self._stack.__exit__(exc_type, exc_value, traceback)
        return False

    def _check_context(self) -> None:
        if self._query_session is None:
            raise TypeError("Cannot use this object outside context.")

    @property
    def dry_run(self) -> bool:
        """True when the dry-run option is set."""
        return self.config.dry_run

    @property
    def session(self) -> Session | DryRunSession:
        """Session used for running database updates."""
        self._check_context()
        return self._update_session

    @property
    def metadata(self) -> ApdbMetadata:
        """Metadata table interface (`ApdbMetadata`)."""
        self._check_context()
        assert self._query_session is not None
        return ApdbMetadata(self._query_session, self.keyspace, update_session=self._update_session)

    @property
    def schema(self) -> Schema:
        """Helper instance for schema queries (`Scchema`)."""
        self._check_context()
        assert self._query_session is not None
        return Schema(self._query_session, self.keyspace, self.get_apdb_config())

    def get_mig_option(self, option: str) -> str | None:
        """Retrieve option that was passed on the command line.

        Options are passed to migration script using
        `--options option_name=option_value` syntax, multiple `--options` can
        be specified.

        Parameters
        ----------
        option : `str`
            The name of the option.

        Returns
        -------
        option_value : `str` or `None`
            Option value or `None` if option was not provided.
        """
        return self.config.get_section_option("dax_apdb_migrate_options", option)

    @property
    def keyspace(self) -> str:
        """Keyspace name (`str`)."""
        return self.db.keyspace

    def qoute_id(self, id_name: str) -> str:
        """Return properly quoted ID, right now all IDs are quoted.

        Parameters
        ----------
        id_name : `str`
            ID string.

        Returns
        -------
        quoted_id : `str`
            Quoted ID string.
        """
        return f'"{id_name}"'

    def qoute_ids(self, id_names: Iterable[str]) -> list[str]:
        """Return properly quoted IDs, right now all IDs are quoted.

        Parameters
        ----------
        id_names : `~collections.abc.Iterable` [`str`]
            ID strings.

        Returns
        -------
        quoted_ids : `list` [`str`]
            Quoted ID strings.
        """
        return [f'"{id_name}"' for id_name in id_names]

    def query(
        self,
        query: str | cassandra.query.Statement,
        parameters: Sequence | Mapping | None = None,
        *,
        timeout: Any | None = _NOT_SET,
    ) -> Any:
        """Run a query against Cassandra backend, should only be used to
        execute SELECT queries.

        Parameters
        ----------
        query : `str` or `cassandra.query.Statement`
            Query string or `cassandra.query.Statement` instance. Only
            SELECT queries are allowed here.
        parameters : `~collections.abc.Sequence` or `~collections.abc.Mapping`
            Query parameters.
        timeout : `float` or `None`, optional
            Timeout in seconds or `None` for no timeout. If not specified then
            default timeout is used.
        """
        self._check_context()
        assert self._query_session is not None
        if timeout is _NOT_SET:
            return self._query_session.execute(query, parameters)
        else:
            return self._query_session.execute(query, parameters, timeout=timeout)

    def query_concurrent(
        self,
        statements_and_parameters: list[tuple[str | cassandra.query.Statement, tuple]],
        concurrency: int = 100,
        raise_on_first_error: bool = True,
        execution_profile: Any = EXEC_PROFILE_DEFAULT,
    ) -> Generator[tuple[bool, Any]]:
        """Run many queries concurrently against Cassandra backend, should only
        be used to execute SELECT queries.

        Parameters
        ----------
        statements_and_parameters
            List of queries and their parameters.
        concurrency
            Number of queries to execute concurrently.
        raise_on_first_error
            If `True` execution will stop after the first failed statement.
        execution_profile
            Execution profile to use for queries.
        """
        self._check_context()
        assert self._query_session is not None
        return self._query_session.execute_concurrent(
            statements_and_parameters,
            concurrency=concurrency,
            raise_on_first_error=raise_on_first_error,
            results_generator=True,
            execution_profile=execution_profile,
        )

    def update(
        self, query: str | cassandra.query.Statement, parameters: Sequence | Mapping | None = None
    ) -> Any:
        """Run a query against Cassandra backend or print the query if dry-run
        option is set, should be used to execute all modifying queries.

        Parameters
        ----------
        query : `str` or `cassandra.query.Statement`
            Query string or `cassandra.query.Statement` instance.
        parameters : `~collections.abc.Sequence` or `~collections.abc.Mapping`
            Query parameters.
        """
        self._check_context()
        assert self._update_session is not None
        return self._update_session.execute(query, parameters)

    def update_concurrent(
        self,
        statements_and_parameters: list[tuple[str | cassandra.query.Statement, tuple]],
        concurrency: int = 100,
        raise_on_first_error: bool = True,
        execution_profile: Any = EXEC_PROFILE_DEFAULT,
    ) -> Generator[tuple[bool, Any]]:
        """Run many queries against Cassandra backend or print the query if
        dry-run option is set, should be used to execute modifying queries.

        Parameters
        ----------
        statements_and_parameters
            List of queries and their parameters.
        concurrency
            Number of queries to execute concurrently.
        raise_on_first_error
            If `True` execution will stop after the first failed statement.
        execution_profile
            Execution profile to use for queries.
        """
        self._check_context()
        assert self._update_session is not None
        return self._update_session.execute_concurrent(
            statements_and_parameters,
            concurrency=concurrency,
            raise_on_first_error=raise_on_first_error,
            results_generator=True,
            execution_profile=execution_profile,
        )

    def get_apdb_config(self) -> dict[str, Any]:
        """Return frozen part of APDB config from metadata."""
        config_json = self.metadata.get(self.metadataConfigKey)
        if not config_json:
            raise LookupError(f"Cannot find {self.metadataConfigKey} in metadata table.")
        return json.loads(config_json)

    def store_apdb_config(self, config: dict[str, Any]) -> None:
        """Store frozen part of APDB config to metadata.

        Parameters
        ----------
        config
            Configuration to store.
        """
        json_str = json.dumps(config)
        self.metadata.insert(self.metadataConfigKey, json_str)

    def has_replicas(self) -> bool:
        """Return True if replication is enabled."""
        apdb_config = self.get_apdb_config()
        return apdb_config["enable_replica"]

    def update_tree_version(self, tree: str, version: str) -> None:
        """Update version for the specified tree.

        Parameters
        ----------
        tree : `str`
            Tree name.
        version : `str`
            New version string.
        """
        self.metadata.insert(f"version:{tree}", version)

    def require_revision(self, revision_str: str, exact: bool = False) -> None:
        """Check that existing revision of some tree satisfies requirement.

        Parameters
        ----------
        revision_str : `str`
            Revision string in format "<tree>_<version>", e.g. "schema_1.2.3".
        exact : `bool`
            If True require exact match, othervise current version should be
            greater or equal the one in ``revision``.
        """
        tree, version_req_str = revision.unpack_revision(revision_str)
        if tree is None or version_req_str is None:
            raise ValueError(f"Failed to parse revision string '{revision_str}'")
        version_req = tuple(int(v) for v in version_req_str.split("."))

        version_str = self.metadata.get(f"version:{tree}")
        if version_str is None:
            raise LookupError(f"Cannot find 'version:{tree}' in metadata.")
        version = tuple(int(v) for v in version_str.split("."))
        if exact and version != version_req:
            raise ValueError(
                f"Existing version for {tree} ({version_str}) "
                f"does not match requested version ({version_req_str})"
            )
        if not exact and version < version_req:
            raise ValueError(
                f"Existing version for {tree} ({version_str}) "
                f"is older than requested version ({version_req_str})"
            )
