"""Wraps a release archive's superheavy binary in a wheel, so that pip, pipx and uv install it
and "uvx superheavy" runs it.

usage: wheel.py <version> <superheavy-<target>.tar.gz> <output directory>
       wheel.py <version>    prints the PyPI version of a Cargo version, or fails

A Cargo prerelease X.Y.Z-alpha.N, -beta.N or -rc.N becomes X.Y.ZaN, X.Y.ZbN or X.Y.ZrcN on PyPI;
any other prerelease or build metadata has no PyPI version and is refused.

The wheel holds the same binary as the archive. The Linux binaries are static, so one wheel
serves both glibc (manylinux) and musl (musllinux) systems.
"""

import base64
import hashlib
import io
import re
import sys
import tarfile
import zipfile
from pathlib import Path

PLATFORMS = {
    "aarch64-apple-darwin": ["macosx_11_0_arm64"],
    "x86_64-apple-darwin": ["macosx_11_0_x86_64"],
    "aarch64-unknown-linux-musl": [
        "manylinux_2_17_aarch64",
        "manylinux2014_aarch64",
        "musllinux_1_1_aarch64",
    ],
    "x86_64-unknown-linux-musl": [
        "manylinux_2_17_x86_64",
        "manylinux2014_x86_64",
        "musllinux_1_1_x86_64",
    ],
}

SUMMARY = "Superheavy, a read layer in front of Snowflake that answers eligible reads from DuckDB."

DESCRIPTION = """# Superheavy

Superheavy is a read layer in front of Snowflake. It keeps open Iceberg copies of the tables your
reads touch in your own S3 bucket and answers eligible read queries from DuckDB, sending everything
else to Snowflake.

This package installs the `superheavy` command. Run it without installing anything:

```sh
uvx superheavy estimate
```

See https://github.com/superheavy-dev/superheavy for the documentation.
"""


def record_hash(data):
    digest = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=")
    return "sha256=" + digest.decode()


def entry(arcname, mode):
    info = zipfile.ZipInfo(arcname, date_time=(1980, 1, 1, 0, 0, 0))
    info.external_attr = (0o100000 | mode) << 16
    info.compress_type = zipfile.ZIP_DEFLATED
    return info


def pypi_version(version):
    match = re.fullmatch(
        r"((?:0|[1-9]\d*)\.(?:0|[1-9]\d*)\.(?:0|[1-9]\d*))(?:-(alpha|beta|rc)\.(0|[1-9]\d*))?",
        version,
    )
    if not match:
        sys.exit(f"{version} has no PyPI version; use X.Y.Z or X.Y.Z-alpha.N, -beta.N or -rc.N")
    release, stage, number = match.groups()
    return release + ({"alpha": "a", "beta": "b", "rc": "rc"}[stage] + number if stage else "")


def main(version, archive, out):
    version = pypi_version(version)
    archive = Path(archive)
    target = re.fullmatch(r"superheavy-(.+)\.tar\.gz", archive.name)
    if not target or target[1] not in PLATFORMS:
        sys.exit(f"{archive.name} is not a superheavy-<target>.tar.gz archive of a known target")
    platforms = PLATFORMS[target[1]]
    with tarfile.open(archive) as tar:
        binary = tar.extractfile("superheavy").read()
        licence = tar.extractfile("LICENSE").read()

    name = f"superheavy-{version}"
    dist_info = f"{name}.dist-info"
    metadata = "\n".join(
        [
            "Metadata-Version: 2.4",
            "Name: superheavy",
            f"Version: {version}",
            f"Summary: {SUMMARY}",
            "License-Expression: Apache-2.0",
            "License-File: LICENSE",
            "Project-URL: Source, https://github.com/superheavy-dev/superheavy",
            "Classifier: Environment :: Console",
            "Classifier: Programming Language :: Rust",
            "Classifier: Topic :: Database",
            "Description-Content-Type: text/markdown",
            "",
            DESCRIPTION,
        ]
    )
    wheel = "".join(
        line + "\n"
        for line in [
            "Wheel-Version: 1.0",
            "Generator: superheavy packaging/pypi/wheel.py",
            "Root-Is-Purelib: false",
            *(f"Tag: py3-none-{platform}" for platform in platforms),
        ]
    )
    files = [
        (f"{name}.data/scripts/superheavy", binary, 0o755),
        (f"{dist_info}/licenses/LICENSE", licence, 0o644),
        (f"{dist_info}/METADATA", metadata.encode(), 0o644),
        (f"{dist_info}/WHEEL", wheel.encode(), 0o644),
    ]

    path = Path(out) / f"{name}-py3-none-{'.'.join(platforms)}.whl"
    path.parent.mkdir(parents=True, exist_ok=True)
    record = io.StringIO()
    with zipfile.ZipFile(path, "w") as whl:
        for arcname, data, mode in files:
            whl.writestr(entry(arcname, mode), data)
            record.write(f"{arcname},{record_hash(data)},{len(data)}\n")
        record.write(f"{dist_info}/RECORD,,\n")
        whl.writestr(entry(f"{dist_info}/RECORD", 0o644), record.getvalue())
    print(path)


if __name__ == "__main__":
    if len(sys.argv) == 2:
        print(pypi_version(sys.argv[1]))
    elif len(sys.argv) == 4:
        main(*sys.argv[1:])
    else:
        sys.exit(__doc__)
