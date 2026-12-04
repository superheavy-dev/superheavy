"""Writes the Homebrew formula for a release to stdout.

usage: formula.py <version> <directory with the release's superheavy-<target>.tar.gz.sha256 files>
"""

import os
import sys
from pathlib import Path

TEMPLATE = """class Superheavy < Formula
  desc "Read layer in front of Snowflake that answers eligible reads from DuckDB"
  homepage "https://github.com/{repo}"
  version "{version}"
  license "Apache-2.0"

  on_macos do
    on_arm do
      url "{base}/superheavy-aarch64-apple-darwin.tar.gz"
      sha256 "{aarch64-apple-darwin}"
    end
    on_intel do
      url "{base}/superheavy-x86_64-apple-darwin.tar.gz"
      sha256 "{x86_64-apple-darwin}"
    end
  end

  on_linux do
    on_arm do
      url "{base}/superheavy-aarch64-unknown-linux-musl.tar.gz"
      sha256 "{aarch64-unknown-linux-musl}"
    end
    on_intel do
      url "{base}/superheavy-x86_64-unknown-linux-musl.tar.gz"
      sha256 "{x86_64-unknown-linux-musl}"
    end
  end

  def install
    bin.install "superheavy"
  end

  test do
    assert_match version.to_s, shell_output("#{{bin}}/superheavy --version")
  end
end
"""

TARGETS = [
    "aarch64-apple-darwin",
    "x86_64-apple-darwin",
    "aarch64-unknown-linux-musl",
    "x86_64-unknown-linux-musl",
]


def main(version, directory, base=None):
    repo = os.environ.get("GITHUB_REPOSITORY", "superheavy-dev/superheavy")
    digests = {}
    for target in TARGETS:
        line = (Path(directory) / f"superheavy-{target}.tar.gz.sha256").read_text().split()
        digests[target] = line[0]
    base = base or f"https://github.com/{repo}/releases/download/v{version}"
    sys.stdout.write(TEMPLATE.format(repo=repo, version=version, base=base, **digests))


if __name__ == "__main__":
    if len(sys.argv) not in (3, 4):
        sys.exit(__doc__)
    main(*sys.argv[1:])
