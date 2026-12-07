# Releasing

Every release ships the same `superheavy` binary through three channels: the install script,
Homebrew and PyPI. `.github/workflows/release.yml` builds it for macOS (arm64, x86_64) and Linux
(arm64, x86_64). The Linux binaries are built in Alpine and linked statically, so they run on any
distribution, glibc or musl.

## Cut a release

1. Set `version` under `[workspace.package]` in `Cargo.toml` and merge it.
2. Push a tag that names it: `git tag v0.1.0 && git push origin v0.1.0`.

The workflow refuses a tag that does not match the workspace version. It then:

- builds `superheavy-<target>.tar.gz` and `superheavy-<target>.tar.gz.sha256` for each target;
- installs the Linux x86_64 archive with `install.sh` and its wheel with pip, and checks both
  print the version;
- creates the GitHub release with the archives, their checksums, `superheavy.rb`, the
  Homebrew formula for this version, and `docker-compose.yml` with its image pinned to this
  version;
- publishes the wheels to PyPI.

Pull requests that change the workflow, the install script, this directory, `crates/cli` or
`deploy/docker-compose.yml` run every step except the last two.

`.github/workflows/container.yml` publishes the image `ghcr.io/superheavy-dev/superheavy:<version>`
for the same tag, then the Helm chart `oci://ghcr.io/superheavy-dev/charts/superheavy` with
version and appVersion `<version>`. `chart.sh` stamps every file with the tagged commit's time,
so rerunning the job pushes the same bytes and the same manifest. Both jobs refuse a tag that
does not match the workspace version. The first push creates the chart package as private; make it
public once in the organization's package settings.

## Install script

`install.sh` downloads `releases/latest/download/superheavy-<target>.tar.gz`, checks it against
its `.sha256` file, and installs `superheavy` to `~/.local/bin`. On an Apple silicon Mac it picks
the arm64 build even when the shell runs under Rosetta.

## Homebrew

`brew install superheavy-dev/tap/superheavy` reads the tap repository
`github.com/superheavy-dev/homebrew-tap`:

```text
homebrew-tap/
  README.md
  Formula/
    superheavy.rb
```

For each release, copy the `superheavy.rb` attached to the GitHub release to
`Formula/superheavy.rb` in the tap. `homebrew/formula.py` writes it from the release's
checksum files.

## PyPI

`pypi/wheel.py` wraps each archive's binary in a wheel named `superheavy` with the binary as its
only script, so `pip install superheavy`, `pipx install superheavy` and `uvx superheavy` all run
the same binary as the archive. The publish step uses PyPI trusted publishing, which needs no
token: the PyPI project `superheavy` must list this repository's `release.yml` workflow and the
`pypi` environment as a trusted publisher.
