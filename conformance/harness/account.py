"""The Snowflake account and key-pair identity every suite runs as."""

import base64
import dataclasses
import os
import pathlib
import re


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


def redactor(private_key_path: str):
    """A function that removes the private key, in the encodings clients print it, and key-pair login tokens from text."""
    pem = pathlib.Path(private_key_path).read_text()
    lines = [line.strip() for line in pem.splitlines() if line.strip() and not line.startswith("-----")]
    der = base64.b64decode("".join(lines))
    url_safe = base64.urlsafe_b64encode(der).decode()
    secrets = sorted({url_safe, url_safe.replace("=", "%3D"), base64.b64encode(der).decode(), der.hex(), *(line for line in lines if len(line) >= 16)}, key=len, reverse=True)
    token = re.compile(r"eyJ[\w-]+\.eyJ[\w-]+\.[\w-]+")

    def redact(text: str) -> str:
        for secret in secrets:
            text = text.replace(secret, "[private key]")
        return token.sub("[key-pair token]", text)

    return redact
