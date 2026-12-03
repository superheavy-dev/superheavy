"""Pytest plugin loaded into snowflake-connector-python 4.x's own test run.

It supplies the connection parameters the connector's tests import from test/parameters.py, puts
every worker's objects in a schema named by the conformance run, deselects the tests the suite does
not run, and stops tests from rerunning themselves so flakiness stays visible.
"""

import json
import os
import sys
import types

PARAMETERS_VARIABLE = "SUPERHEAVY_CONFORMANCE_PARAMETERS"
SCHEMA_VARIABLE = "SUPERHEAVY_CONFORMANCE_SCHEMA"
SELECTED_VARIABLE = "SUPERHEAVY_CONFORMANCE_SELECTED"

ENDPOINT_FREE_FIXTURES = frozenset({"wiremock_client", "conn_cnx_wiremock", "db_wiremock", "default_db_wiremock_parameters",
                                    "wiremock_target_proxy_pair", "wiremock_backend_storage_proxy", "wiremock_two_proxies_backend",
                                    "mitm_proxy"})
EXCLUDED = {
    "test/integ/test_connection.py::test_qcc_tracks_multi_database_hybrid_tables": "creates databases",
    "test/integ/test_key_pair_authentication.py::test_different_key_length": "creates a user as ACCOUNTADMIN",
    "test/integ/test_key_pair_authentication.py::test_multiple_key_pair": "creates a user as ACCOUNTADMIN",
}


def install_parameters():
    path = os.environ.get(PARAMETERS_VARIABLE)
    if not path:
        raise RuntimeError(f"{PARAMETERS_VARIABLE} is not set")
    with open(path) as parameters:
        module = types.ModuleType("test.parameters")
        module.CONNECTION_PARAMETERS = json.load(parameters)
    sys.modules["test.parameters"] = module


install_parameters()


def pytest_plugin_registered(plugin, manager):
    if getattr(plugin, "__name__", None) == "test.integ.conftest":
        worker = os.environ.get("PYTEST_XDIST_WORKER", "main").upper()
        plugin.TEST_SCHEMA = f"{os.environ[SCHEMA_VARIABLE]}_{worker}"


def excluded(item) -> bool:
    return bool(set(item.fixturenames) & ENDPOINT_FREE_FIXTURES) or item.nodeid.split("[", 1)[0] in EXCLUDED


def pytest_collection_modifyitems(config, items):
    dropped = [item for item in items if excluded(item)]
    if dropped:
        config.hook.pytest_deselected(items=dropped)
        items[:] = [item for item in items if not excluded(item)]
    for item in items:
        item.own_markers = [mark for mark in item.own_markers if mark.name != "flaky"]


def pytest_collection_finish(session):
    selected = os.environ.get(SELECTED_VARIABLE)
    if selected and getattr(session.config, "workerinput", {}).get("workerid", "gw0") == "gw0":
        with open(selected, "w") as listing:
            listing.writelines(f"{item.nodeid}\n" for item in session.items)
