"""Where clients connect: Snowflake itself, or a Superheavy front door in front of it.

Every suite takes its host, port, protocol and trust settings from an Endpoint, so changes to how
clients reach the front door stay in this module.
"""

import dataclasses
import urllib.parse


@dataclasses.dataclass(frozen=True)
class Endpoint:
    protocol: str
    host: str
    port: int
    ca_file: str | None
    direct: bool

    @property
    def label(self) -> str:
        return "direct" if self.direct else f"{self.protocol}://{self.host}:{self.port}"

    @property
    def url(self) -> str:
        return f"{self.protocol}://{self.host}:{self.port}"


def account_host(account: str) -> str:
    return f"{account.lower()}.snowflakecomputing.com"


def parse(spec: str, account: str, ca_file: str | None) -> Endpoint:
    if spec == "direct":
        if ca_file:
            raise ValueError("--ca-file applies only to a front-door endpoint")
        return Endpoint("https", account_host(account), 443, None, True)
    url = urllib.parse.urlsplit(spec)
    if url.scheme not in ("http", "https") or not url.hostname:
        raise ValueError(f"endpoint must be 'direct' or http(s)://host[:port], got {spec!r}")
    if url.path not in ("", "/") or url.query or url.fragment:
        raise ValueError(f"endpoint must not carry a path or query: {spec!r}")
    port = url.port or (443 if url.scheme == "https" else 80)
    return Endpoint(url.scheme, url.hostname, port, ca_file, False)
