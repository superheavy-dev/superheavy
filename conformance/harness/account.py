"""The Snowflake account and key-pair identity every suite runs as."""

import dataclasses
import os


@dataclasses.dataclass(frozen=True)
class Account:
    account: str
    user: str
    private_key_path: str
    role: str
    warehouse: str
    database: str


VARIABLES = {
    "account": "SNOWFLAKE_ACCOUNT",
    "user": "SNOWFLAKE_USER",
    "private_key_path": "SNOWFLAKE_PRIVATE_KEY_PATH",
    "role": "SNOWFLAKE_ROLE",
    "warehouse": "SNOWFLAKE_WAREHOUSE",
    "database": "SNOWFLAKE_DATABASE",
}


def from_env() -> Account:
    missing = [name for name in VARIABLES.values() if not os.environ.get(name)]
    if missing:
        raise SystemExit(f"error: set {', '.join(missing)}")
    values = {field: os.environ[name] for field, name in VARIABLES.items()}
    values["private_key_path"] = os.path.abspath(os.path.expanduser(values["private_key_path"]))
    return Account(**values)


def connect(account: Account):
    import snowflake.connector

    return snowflake.connector.connect(
        account=account.account,
        user=account.user,
        private_key_file=account.private_key_path,
        role=account.role,
        warehouse=account.warehouse,
        database=account.database,
        session_parameters={"QUERY_TAG": "superheavy-conformance", "TIMEZONE": "UTC"},
    )
