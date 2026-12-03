import os

CA_FILE_VARIABLE = "SUPERHEAVY_CONFORMANCE_CA_FILE"

ca_file = os.environ.get(CA_FILE_VARIABLE)
if ca_file:
    import snowflake.connector

    connect = snowflake.connector.connect

    # snowflake-connector-python 5.x takes a custom CA only as connect(extra_root_store_path=...), and
    # dbt-snowflake's profile has no field that reaches it.
    def connect_trusting_ca_file(*args, **kwargs):
        kwargs.setdefault("extra_root_store_path", ca_file)
        return connect(*args, **kwargs)

    snowflake.connector.connect = connect_trusting_ca_file
