"""The systems a run measures, each opened as one client connection per viewer."""

import dataclasses
import os
import pathlib
import re
import time


@dataclasses.dataclass(frozen=True)
class Snowflake:
    """A Snowflake warehouse reached with Snowflake's own Python driver."""

    warehouse: str

    @property
    def label(self) -> str:
        return f"snowflake:{self.warehouse}"


@dataclasses.dataclass(frozen=True)
class Pgwire:
    """A `superheavy serve` Postgres listener (`[pgwire]`), signed in with a per-tenant JWT as the password."""

    host: str
    port: int
    token_key: pathlib.Path
    claims: tuple

    @property
    def label(self) -> str:
        return "superheavy:pgwire"


def parse(text: str):
    """Parses `snowflake:<WAREHOUSE>` or `pgwire:<host>:<port>`."""
    kind, _, rest = text.partition(":")
    if kind == "snowflake":
        if not rest or ":" in rest:
            raise SystemExit(f"error: {text!r}: expected snowflake:<WAREHOUSE>")
        return Snowflake(rest.upper())
    if kind == "pgwire":
        host, _, port = rest.rpartition(":")
        key = os.environ.get("SUPERHEAVY_TENANT_KEY")
        if not host or not port.isdigit() or not key:
            raise SystemExit(f"error: {text!r}: expected pgwire:<host>:<port> with SUPERHEAVY_TENANT_KEY set")
        claims = tuple(
            (name, value)
            for name, value in (("iss", os.environ.get("SUPERHEAVY_TENANT_ISSUER")), ("aud", os.environ.get("SUPERHEAVY_TENANT_AUDIENCE")))
            if value
        )
        return Pgwire(host, int(port), pathlib.Path(key).expanduser(), claims)
    raise SystemExit(f"error: {text!r}: expected snowflake:... or pgwire:...")


class SnowflakeSession:
    def __init__(self, target: Snowflake, account, tag: str, cached: bool):
        import snowflake.connector

        self.connection = snowflake.connector.connect(
            account=account.account,
            user=account.user,
            private_key_file=account.private_key_path,
            role=account.role,
            warehouse=target.warehouse,
            database=account.database,
            session_parameters={
                "QUERY_TAG": tag,
                "TIMEZONE": "UTC",
                "USE_CACHED_RESULT": cached,
                "STATEMENT_TIMEOUT_IN_SECONDS": 120,
            },
        )
        self.cursor = self.connection.cursor()

    def run(self, sql: str):
        self.cursor.execute(sql)
        return [column[0].lower() for column in self.cursor.description], self.cursor.fetchall()

    def close(self):
        self.connection.close()


class PgwireSession:
    def __init__(self, target: Pgwire, account, tenant: str):
        import jwt
        import psycopg

        claims = {"tenant_id": tenant, "exp": int(time.time()) + 3600, **dict(target.claims)}
        token = jwt.encode(claims, target.token_key.read_text(), algorithm="RS256")
        self.connection = psycopg.connect(
            host=target.host,
            port=target.port,
            dbname=account.database,
            user="dashboard",
            password=token,
            sslmode="disable",
            autocommit=True,
            connect_timeout=30,
        )

    def run(self, sql: str):
        cursor = self.connection.execute(sql)
        return [column.name.lower() for column in cursor.description], cursor.fetchall()

    def close(self):
        self.connection.close()


def open_session(target, account, tenant: str, tag: str, cached: bool):
    if isinstance(target, Snowflake):
        return SnowflakeSession(target, account, tag, cached)
    return PgwireSession(target, account, tenant)


REFUSAL = re.compile(r"from the copy: ([a-z_]+)")


def error_code(error: Exception) -> str:
    code = type(error).__name__
    for attribute in ("sqlstate", "errno"):
        value = getattr(error, attribute, None)
        if value:
            code = f"{code}:{value}"
            break
    refusal = REFUSAL.search(str(error))
    return f"{code}:{refusal.group(1)}" if refusal else code
