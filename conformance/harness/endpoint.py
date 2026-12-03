"""Where clients connect: Snowflake itself, or a Superheavy front door in front of it.

Every suite takes its host, port, protocol and trust settings from an Endpoint, so changes to how
clients reach the front door stay in this module.
"""

import dataclasses
import ipaddress
import pathlib
import socket
import subprocess
import tempfile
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


LOOPBACK_HOSTS = ("localhost", "127.0.0.1", "::1")


def container_host(endpoint: Endpoint) -> str:
    return "host.docker.internal" if endpoint.host in LOOPBACK_HOSTS else endpoint.host


def docker_args(endpoint: Endpoint) -> list[str]:
    """Docker run arguments that let a container reach the endpoint under the name container_host gives it."""
    if endpoint.direct:
        return []
    host = container_host(endpoint)
    if host != endpoint.host or resolves_to_loopback(host):
        return ["--add-host", f"{host}:host-gateway"]
    return []


def resolves_to_loopback(host: str) -> bool:
    try:
        addresses = {info[4][0] for info in socket.getaddrinfo(host, None)}
    except socket.gaierror:
        return False
    return bool(addresses) and all(ipaddress.ip_address(address.split("%")[0]).is_loopback for address in addresses)


def account_host(account: str) -> str:
    return f"{account.lower()}.snowflakecomputing.com"


def parse(spec: str, account: str, ca_file: str | None) -> Endpoint:
    if spec == "direct":
        if ca_file:
            raise ValueError("--ca-file applies only to a front-door endpoint")
        return Endpoint("https", account_host(account), 443, None, True)
    url = urllib.parse.urlsplit(spec)
    if url.scheme != "https" or not url.hostname:
        raise ValueError("endpoint must be 'direct' or https://host[:port]")
    if url.username is not None or url.password is not None:
        raise ValueError("endpoint must not carry credentials; the suites authenticate with the key pair")
    if url.path not in ("", "/") or url.query or url.fragment:
        raise ValueError("endpoint must not carry a path, query or fragment")
    return Endpoint("https", url.hostname, url.port or 443, ca_file, False)


def node_trust_env(endpoint: Endpoint) -> dict[str, str]:
    """Environment that makes a Node.js client trust the endpoint's CA bundle, or none for public trust."""
    return {"NODE_EXTRA_CA_CERTS": endpoint.ca_file} if endpoint.ca_file else {}


def java_trust_options(endpoint: Endpoint, store, keytool: str) -> list[str]:
    """JVM options that make a Java client trust the endpoint's CA bundle, or none for public trust."""
    if not endpoint.ca_file:
        return []
    store = pathlib.Path(store)
    store.unlink(missing_ok=True)
    bundle = pathlib.Path(endpoint.ca_file).read_text()
    marker = "-----END CERTIFICATE-----"
    certificates = [block + marker for block in bundle.split(marker) if "-----BEGIN CERTIFICATE-----" in block]
    with tempfile.TemporaryDirectory() as scratch:
        for index, certificate in enumerate(certificates):
            pem = pathlib.Path(scratch) / f"{index}.pem"
            pem.write_text(certificate.strip() + "\n")
            subprocess.run(
                [keytool, "-importcert", "-noprompt", "-alias", f"ca-{index}", "-file", str(pem),
                 "-keystore", str(store), "-storetype", "PKCS12", "-storepass", "conformance"],
                check=True,
                stdout=subprocess.DEVNULL,
            )
    return [f"-Djavax.net.ssl.trustStore={store}", "-Djavax.net.ssl.trustStoreType=PKCS12", "-Djavax.net.ssl.trustStorePassword=conformance"]
