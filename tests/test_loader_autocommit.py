"""Regression test: loader connection must disable autocommit.

COPY + OPS.BATCH_LOADS + OPS.RUN_RECONCILIATION are written as one
transaction in load_manifest(); the Snowflake connector defaults to
autocommit=True, which would commit COPY on its own. A crash before the
LOADED row then makes every retry hit COPY load-history (loaded=0) and
fail daily. connection() must pass autocommit=False.
"""

import sys
import types

from ingestion.snowflake_loader import connection


def test_connection_disables_autocommit(monkeypatch):
    captured = {}

    def fake_connect(**kwargs):
        captured.update(kwargs)
        return object()

    fake_connector = types.ModuleType("snowflake.connector")
    fake_connector.connect = fake_connect
    fake_package = types.ModuleType("snowflake")
    fake_package.connector = fake_connector
    monkeypatch.setitem(sys.modules, "snowflake", fake_package)
    monkeypatch.setitem(sys.modules, "snowflake.connector", fake_connector)

    monkeypatch.setenv("SNOWFLAKE_ACCOUNT", "acct")
    monkeypatch.setenv("SNOWFLAKE_USER", "user@example.com")
    monkeypatch.setenv("SNOWFLAKE_PASSWORD", "secret")
    monkeypatch.delenv("SNOWFLAKE_LOADER_ROLE", raising=False)
    monkeypatch.delenv("SNOWFLAKE_WAREHOUSE", raising=False)

    connection()

    assert captured["autocommit"] is False
    assert captured["role"] == "SALESFORCE_LOADER"
    assert captured["warehouse"] == "SALESFORCE_COMPUTE_XSMALL"
    assert captured["database"] == "SALESFORCE_ANALYTICS_DB"
    assert captured["schema"] == "RAW"
