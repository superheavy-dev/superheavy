#!/bin/sh
set -eu

repo="superheavy-dev/superheavy"
bin_dir="$HOME/.local/bin"

fail() {
    printf 'superheavy install: %s\n' "$1" >&2
    exit 1
}

case "$(uname -s)" in
    Darwin) os=apple-darwin ;;
    Linux) os=unknown-linux-musl ;;
    *) fail "there is no build for $(uname -s); build it with: cargo install --locked --git https://github.com/$repo superheavy" ;;
esac

case "$(uname -m)" in
    arm64 | aarch64) arch=aarch64 ;;
    x86_64 | amd64)
        arch=x86_64
        if [ "$os" = apple-darwin ] && [ "$(sysctl -n sysctl.proc_translated 2>/dev/null || true)" = 1 ]; then
            arch=aarch64
        fi
        ;;
    *) fail "there is no build for $(uname -m); build it with: cargo install --locked --git https://github.com/$repo superheavy" ;;
esac

archive="superheavy-$arch-$os.tar.gz"
url="https://github.com/$repo/releases/latest/download/$archive"

if command -v curl >/dev/null 2>&1; then
    download() { curl --proto '=https' --tlsv1.2 --fail --silent --show-error --location "$1" --output "$2"; }
elif command -v wget >/dev/null 2>&1; then
    download() { wget --https-only --quiet "$1" --output-document "$2"; }
else
    fail "needs curl or wget"
fi

if command -v sha256sum >/dev/null 2>&1; then
    sha256() { sha256sum "$1" | cut -d ' ' -f 1; }
elif command -v shasum >/dev/null 2>&1; then
    sha256() { shasum -a 256 "$1" | cut -d ' ' -f 1; }
else
    fail "needs sha256sum or shasum to check the download"
fi

tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
trap 'exit 130' INT TERM

download "$url" "$tmp/$archive" || fail "could not download $url"
download "$url.sha256" "$tmp/$archive.sha256" || fail "could not download $url.sha256"
expected="$(cut -d ' ' -f 1 <"$tmp/$archive.sha256")"
actual="$(sha256 "$tmp/$archive")"
[ "$actual" = "$expected" ] || fail "$archive has SHA-256 $actual, but the release lists $expected"

tar -xzf "$tmp/$archive" -C "$tmp" superheavy
mkdir -p "$bin_dir"
cp "$tmp/superheavy" "$bin_dir/.superheavy.$$"
chmod 755 "$bin_dir/.superheavy.$$"
mv -f "$bin_dir/.superheavy.$$" "$bin_dir/superheavy"

printf 'Installed %s to %s\n' "$("$bin_dir/superheavy" --version)" "$bin_dir/superheavy"
case ":$PATH:" in
    *":$bin_dir:"*) ;;
    *) printf '%s is not on your PATH. Add it with:\n  export PATH="%s:%s"\n' "$bin_dir" "$bin_dir" "\$PATH" ;;
esac
