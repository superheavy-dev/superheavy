"""Pytest plugin loaded into the connector's own test run.

It deselects tests that never reach the endpoint under test (they talk to a local WireMock server or
to a mocked driver core) and tests that create databases, since the conformance account confines
test objects to throwaway schemas. With a Superheavy endpoint that needs its own CA, it adds that
bundle to every connection's trust roots.
"""

import os

ENDPOINT_FREE_FIXTURES = frozenset({"wiremock", "_wiremock_session", "int_test_connection_factory", "mock_db_api", "mock_async_db_api"})
DATABASE_CREATING_FIXTURES = frozenset({"dashed_database"})
DATABASE_CREATING_TESTS = (
    "tests/integ/test_connection.py::TestConnectionInfoReflectsSessionChanges::test_database_reflects_use_database",
    "tests/e2e/query/test_query_context_htap.py::",
)
CA_FILE_VARIABLE = "SUPERHEAVY_CONFORMANCE_CA_FILE"


def pytest_configure(config):
    ca_file = os.environ.get(CA_FILE_VARIABLE)
    if not ca_file:
        return
    import snowflake.connector

    connect = snowflake.connector.connect

    def connect_trusting_ca_file(*args, **kwargs):
        kwargs.setdefault("extra_root_store_path", ca_file)
        return connect(*args, **kwargs)

    snowflake.connector.connect = connect_trusting_ca_file


def excluded(item) -> bool:
    fixtures = set(item.fixturenames)
    return bool(fixtures & ENDPOINT_FREE_FIXTURES or fixtures & DATABASE_CREATING_FIXTURES or item.nodeid.startswith(DATABASE_CREATING_TESTS))


def pytest_collection_modifyitems(config, items):
    dropped = [item for item in items if excluded(item)]
    if dropped:
        config.hook.pytest_deselected(items=dropped)
        items[:] = [item for item in items if not excluded(item)]
