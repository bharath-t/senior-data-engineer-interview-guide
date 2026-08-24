"""
plugins/operators/audit_count_operator.py
==========================================
Custom operator that uses PostgresQueryHook to:
  1. Ensure the pipeline_audit table exists
  2. Count rows in a target table for a given date partition
  3. Fail if the count is below a minimum threshold
  4. Write an audit entry regardless of outcome (via on_execute_complete)

Demonstrates:
  - Subclassing BaseOperator
  - template_fields: partition_date supports {{ ds }} Jinja templates
  - Using a custom hook inside execute()
  - Returning a value (auto-pushed to XCom as key="return_value")

Usage in a DAG (plugins dir is on sys.path, so import `operators`, not `plugins.operators`):
  from operators.audit_count_operator import AuditCountOperator

  check = AuditCountOperator(
      task_id="audit_orders",
      table="orders",
      partition_date="{{ ds }}",   # rendered by Airflow at runtime
      min_rows=1,
      postgres_conn_id="postgres_default",
  )
"""

from __future__ import annotations

from airflow.models.baseoperator import BaseOperator
from airflow.utils.context import Context


class AuditCountOperator(BaseOperator):
    """
    Counts rows in `table` where dt = `partition_date` and writes an
    audit record to pipeline_audit via PostgresQueryHook.

    Args:
        table:           Table name to count rows in (e.g. 'orders').
        partition_date:  Date string for the 'dt' partition column.
                         Supports Jinja templates — use '{{ ds }}'.
        min_rows:        Minimum acceptable row count; raises ValueError if not met.
        postgres_conn_id: Airflow Connection ID for Postgres (default: postgres_default).
    """

    # Declare Jinja-templatable fields — Airflow renders these before execute() is called
    template_fields = ("table", "partition_date")

    ui_color = "#c3e6cb"  # light green — shows in the task box in Graph view

    def __init__(
        self,
        table: str,
        partition_date: str,
        min_rows: int = 0,
        postgres_conn_id: str = "postgres_default",
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        self.table = table
        self.partition_date = partition_date
        self.min_rows = min_rows
        self.postgres_conn_id = postgres_conn_id

    def execute(self, context: Context) -> int:
        """
        Worker entry point.

        Returns the row count (auto-pushed as XCom key='return_value').
        Raises ValueError if count < min_rows.
        """
        # Import inside execute() so module is parseable even without postgres provider.
        # `hooks` is a top-level package because /opt/airflow/plugins is on sys.path.
        from hooks.postgres_query_hook import PostgresQueryHook

        hook = PostgresQueryHook(postgres_conn_id=self.postgres_conn_id)

        # Step 1: ensure audit table exists (idempotent)
        hook.ensure_audit_table()

        # Step 2: count rows
        count = hook.get_partition_count(table=self.table, dt=self.partition_date)

        # Step 3: write audit entry (before raising — we want a record even on failure)
        hook.write_audit_entry(
            dag_id=context["dag"].dag_id,
            table_name=self.table,
            dt=self.partition_date,
            row_count=count,
        )

        # Step 4: enforce minimum threshold
        if count < self.min_rows:
            raise ValueError(
                f"AuditCountOperator: table={self.table} dt={self.partition_date} "
                f"has {count} rows (min_rows={self.min_rows}). Failing task."
            )

        self.log.info(
            "Audit passed: table=%s dt=%s rows=%d (min_rows=%d)",
            self.table, self.partition_date, count, self.min_rows,
        )
        return count   # pushed to XCom as key="return_value"
