"""
plugins/demo_plugin.py
=======================
Registers the custom hook and operator with the Airflow plugin system.

The AirflowPlugin class is optional for *using* the hook/operator — they
are importable from the plugins/ directory regardless. The plugin class
makes them discoverable in the Airflow UI (hook appears in the
"Add Connection" dropdown, operator type is shown in task metadata).

For a production team, consider shipping these as a private
`apache-airflow-providers-mycompany` wheel instead of using the plugins/
folder — it gives you proper versioning and a clean pip install story.
"""

from airflow.plugins_manager import AirflowPlugin

from hooks.postgres_query_hook import PostgresQueryHook
from operators.audit_count_operator import AuditCountOperator


class DemoPlugin(AirflowPlugin):
    name = "demo_plugin"
    hooks = [PostgresQueryHook]
    operators = [AuditCountOperator]
