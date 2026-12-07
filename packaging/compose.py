"""Writes deploy/docker-compose.yml with its image pinned to a release, to stdout.

usage: compose.py <version> <path to deploy/docker-compose.yml>
"""

import re
import sys
from pathlib import Path

IMAGE_TAG = "${SUPERHEAVY_VERSION:?set SUPERHEAVY_VERSION}"
EXPORT = re.compile(r"(#\s+export )SUPERHEAVY_VERSION=\S+ ")


def pin(source: str, version: str) -> str:
    if source.count(IMAGE_TAG) != 1:
        sys.exit(f"expected one image tag {IMAGE_TAG} in the Compose file")
    pinned, exports = EXPORT.subn(r"\1", source.replace(IMAGE_TAG, version))
    if exports != 1:
        sys.exit("expected one 'export SUPERHEAVY_VERSION=' line in the Compose file's header")
    if "SUPERHEAVY_VERSION" in pinned:
        sys.exit("the pinned Compose file still reads SUPERHEAVY_VERSION")
    return pinned


def main() -> None:
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    version, path = sys.argv[1], Path(sys.argv[2])
    if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?", version):
        sys.exit(f"not a release version: {version}")
    sys.stdout.write(pin(path.read_text(), version))


if __name__ == "__main__":
    main()
