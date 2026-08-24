"""
plugins/hooks/postgres_query_hook.py
=====================================
Custom hook that wraps PostgresHook to provide convenience methods for
the local dev Postgres instance.

Demonstrates:
  - Subclassing BaseHook (actually wrapping PostgresHook for Postgres-specific methods)
  - Reading credentials from an Airflow Connection (conn_id)
  - Exposing domain-specific helper methods used by the custom operator

Connection setup (UI or CLI):
  conn_id:   postgres_default
  conn_type: Postgres
  host:      postgres          (the docker-compose service name)
  port:      5432
  login:     airflow
  password:  airflow
  schema:    airflow

Or via CLI inside the scheduler container:
  airflow connections add postgres_default \
    --conn-type postgres \
    --conn-host postgres \
    --conn-port 5432 \
    --conn-login airflow \
    --conn-password airflow \
    --conn-schema airflow
"""

from __future__ import annotations

from typing import Any

from airflow.hooks.base import BaseHook


class PostgresQueryHook(BaseHook):
    """
    Thin wrapper around PostgresHook that adds:
      - ensure_audit_table(): creates the audit_log table if it does not exist
      - get_partition_count(table, dt): returns row count for a date partition
      - write_audit_entry(table, dt, row_count): inserts a run-audit record

    Why wrap instead of using PostgresHook directly?
    This hook encodes *our* conventions (partition column called 'dt', audit
    table schema) so every DAG that needs these operations calls one hook
    rather than duplicating SQL.
    """

    conn_name_attr = "postgres_conn_id"
    default_conn_name = "postgres_default"
    conn_type = "postgres"
    hook_name = "Postgres Query (custom)"

    def __init__(self, postgres_conn_id: str = default_conn_name) -> None:
        super().__init__()
        self.postgres_conn_id = postgres_conn_id
        self._pg_hook: Any = None  # lazy-initialised

    # ------------------------------------------------------------------
    # Internal: get the real PostgresHook (lazy so import is at call time)
    # ------------------------------------------------------------------
    def _hook(self):
        if self._pg_hook is None:
            # Import here so the module is importable even if the
            # postgres provider is not installed (e.g. unit tests)
            from airflow.providers.postgres.hooks.postgres import PostgresHook
            self._pg_hook = PostgresHook(postgres_conn_id=self.postgres_conn_id)
        return self._pg_hook

    def get_conn(self):
        """BaseHook protocol: return a raw connection handle."""
        return self._hook().get_conn()

    # ------------------------------------------------------------------
    # Domain-specific helpers
    # ------------------------------------------------------------------
    def ensure_audit_table(self) -> None:
        """
        Creates the pipeline_audit table if it does not exist.
        Safe to call multiple times (idempotent).
        """
        ddl = """
            CREATE TABLE IF NOT EXISTS pipeline_audit (
                id          SERIAL PRIMARY KEY,
                dag_id      TEXT    NOT NULL,
                table_name  TEXT    NOT NULL,
                dt          DATE    NOT NULL,
                row_count   BIGINT  NOT NULL,
                checked_at  TIMESTAMP WITH TIME ZONE DEFAULT NOW()
            )
        """
        self._hook().run(ddl)
        self.log.info("Ensured pipeline_audit table exists")

    def get_partition_count(self, table: str, dt: str) -> int:
        """
        Returns the row count for a given table + date partition.
        Expects the table to have a column called 'dt' of type DATE.

        Args:
            table: unqualified table name (e.g. 'orders')
            dt:    ISO date string, e.g. '2025-01-15'

        Returns:
            int row count
        """
        # Use parameterised query — never f-string user-controlled table names
        # in real code, but here `table` comes from DAG code, not user input.
        sql = f"SELECT COUNT(*) FROM {table} WHERE dt = %s"  # noqa: S608
        row = self._hook().get_first(sql, parameters=[dt])
        count = row[0] if row else 0
        self.log.info("Table %s dt=%s: %d rows", table, dt, count)
        return count

    def write_audit_entry(
        self,
        dag_id: str,
        table_name: str,
        dt: str,
        row_count: int,
    ) -> None:
        """Appends a row to pipeline_audit."""
        self._hook().run(
            """
            INSERT INTO pipeline_audit (dag_id, table_name, dt, row_count)
            VALUES (%s, %s, %s, %s)
            """,
            parameters=[dag_id, table_name, dt, row_count],
        )
        self.log.info(
            "Wrote audit entry: dag=%s table=%s dt=%s rows=%d",
            dag_id, table_name, dt, row_count,
        )
