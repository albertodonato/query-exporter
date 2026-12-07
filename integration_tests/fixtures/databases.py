from collections.abc import Sequence
from functools import cached_property
from typing import Any, ClassVar

import sqlalchemy as sa
from sqlalchemy.exc import DatabaseError, OperationalError

from .docker import DockerService


class DatabaseServer(DockerService):
    dialect: str

    username = "query_exporter"
    database: str | None = "query_exporter"
    query: ClassVar[dict[str, str]] = {}
    password = "query_exporter"

    startup_wait_timeout = 60.0
    check_query = "SELECT 1"

    def post_init(self) -> None:
        self._metadata = sa.MetaData()

    @property
    def host_dsn(self) -> str:
        """The database connection string for connecting from the host."""
        return sa.URL.create(
            self.dialect,
            username=self.username,
            password=self.password,
            host=self.host_ip,
            port=self.host_port,
            database=self.database,
            query=self.query,
        ).render_as_string(hide_password=False)

    @property
    def dsn(self) -> str:
        """The database connection string for connecting from the container network."""
        return sa.URL.create(
            self.dialect,
            username=self.username,
            password=self.password,
            host=self.name,
            port=self.port,
            database=self.database,
            query=self.query,
        ).render_as_string(hide_password=False)

    def check_ready(self) -> bool:
        """Check if the database accepts queries."""
        try:
            self.execute(self.check_query)
        except (DatabaseError, OperationalError):
            return False

        return True

    def execute(
        self,
        statement: str,
        params: dict[str, Any] | list[dict[str, Any]] | None = None,
    ) -> None:
        """Execute a query."""
        with self._engine.connect() as conn:
            with conn.begin():
                conn.execute(sa.text(statement), params)

    def make_table(
        self,
        table_name: str,
        metrics: Sequence[str],
        labels: Sequence[str] = (),
    ) -> None:
        """Add a table to the database for specified metrics."""
        sa.Table(
            table_name,
            self._metadata,
            *(sa.Column(name, sa.Integer) for name in metrics),
            *(sa.Column(name, sa.String(100)) for name in labels),
        )
        self._metadata.create_all(self._engine)

    def drop_tables(self) -> None:
        """Drop created tables."""
        self._metadata.drop_all(self._engine)
        self._metadata = sa.MetaData()

    def insert_values(
        self, table_name: str, values: list[tuple[str | int, ...]]
    ) -> None:
        table = self._metadata.tables[table_name]
        columns = [column.name for column in table.columns]
        with self._engine.connect() as conn:
            with conn.begin():
                conn.execute(
                    table.insert(), [dict(zip(columns, v)) for v in values]
                )

    @cached_property
    def _engine(self) -> sa.Engine:
        return sa.create_engine(self.host_dsn)


class PostgreSQL(DatabaseServer):
    name = "postgresql"

    image = "postgres"
    port = 5432

    dialect = "postgresql"

    def docker_config(self) -> dict[str, Any]:
        return super().docker_config() | {
            "environment": {
                "POSTGRES_USER": self.username,
                "POSTGRES_PASSWORD": self.password,
                "POSTGRES_DB": self.database,
            },
        }


class MySQL(DatabaseServer):
    name = "mysql"

    image = "mysql"
    port = 3306

    dialect = "mysql"

    def docker_config(self) -> dict[str, Any]:
        return super().docker_config() | {
            "environment": {
                "MYSQL_USER": self.username,
                "MYSQL_PASSWORD": self.password,
                "MYSQL_ROOT_PASSWORD": self.password,
                "MYSQL_DATABASE": self.database,
            },
        }


class MSSQLServer(DatabaseServer):
    name = "mssql"

    image = "mcr.microsoft.com/mssql/server:2022-latest"
    port = 1433

    dialect = "mssql+pymssql"

    username = "sa"
    password = "Query-Exporter-123"
    database = "master"

    def docker_config(self) -> dict[str, Any]:
        return super().docker_config() | {
            "environment": {
                "MSSQL_SA_PASSWORD": self.password,
                "ACCEPT_EULA": "Y",
            },
        }


class Oracle(DatabaseServer):
    name = "oracle"

    image = "gvenzl/oracle-free:slim-faststart"
    port = 1521

    dialect = "oracle+oracledb"

    startup_wait_timeout = 60.0

    database = None
    query: ClassVar[dict[str, str]] = {"service_name": "FREEPDB1"}

    def docker_config(self) -> dict[str, Any]:
        return super().docker_config() | {
            "environment": {
                "APP_USER": self.username,
                "APP_USER_PASSWORD": self.password,
                "ORACLE_RANDOM_PASSWORD": "true",
            },
        }


class IBMDb2(DatabaseServer):
    name = "ibmdb2"

    image = "icr.io/db2_community/db2"
    port = 50000

    dialect = "db2+ibm_db"

    startup_wait_timeout = 300.0
    check_query = "SELECT 1 FROM SYSIBM.SYSDUMMY1"

    username = "db2inst1"
    database = "QE"

    def docker_config(self) -> dict[str, Any]:
        return super().docker_config() | {
            "privileged": True,
            "environment": {
                "DB2INST1_PASSWORD": self.password,
                "DBNAME": self.database,
                "LICENSE": "accept",
                "AUTOCONFIG": "false",
                "ARCHIVE": "false",
            },
        }


DATABASE_SERVERS = {
    server.name: server
    for server in (IBMDb2, MSSQLServer, MySQL, Oracle, PostgreSQL)
}
