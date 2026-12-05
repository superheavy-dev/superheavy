#!/bin/sh
# Runs JdbcProbe.java with Snowflake's JDBC driver against a front door at <host> <port>.
# Started by the drivers test in crates/frontdoor/tests/drivers.rs. Downloads the driver from
# Maven Central into ${XDG_CACHE_HOME:-$HOME/.cache}/superheavy-drivers and checks its SHA-256
# before caching it; a cached copy that fails the check is downloaded again. Needs Java 17 or
# later, from JAVA_HOME or on PATH.
set -eu
version=4.4.1
sha256=cb225d78ac10336669797dfef8588cffb7e3dae689f14120935831b1f6ba2709
cache="${XDG_CACHE_HOME:-$HOME/.cache}/superheavy-drivers"
jar="$cache/snowflake-jdbc-$version.jar"
verified() {
    if command -v sha256sum >/dev/null; then
        echo "$sha256  $1" | sha256sum -c --status -
    else
        echo "$sha256  $1" | shasum -a 256 -c --status -
    fi
}
if [ ! -f "$jar" ] || ! verified "$jar"; then
    mkdir -p "$cache"
    part="$(mktemp "$jar.XXXXXX")"
    trap 'rm -f "$part"' EXIT
    curl -fsSL --retry 3 -o "$part" \
        "https://repo1.maven.org/maven2/net/snowflake/snowflake-jdbc/$version/snowflake-jdbc-$version.jar"
    if ! verified "$part"; then
        echo "jdbc.sh: the downloaded snowflake-jdbc-$version.jar does not have SHA-256 $sha256" >&2
        exit 1
    fi
    mv -f "$part" "$jar"
fi
java="${JAVA_HOME:+$JAVA_HOME/bin/}java"
# Snowflake's JDBC driver reads Arrow results through Apache Arrow, which needs java.nio opened
# on Java 17 and later.
exec "$java" --add-opens=java.base/java.nio=ALL-UNNAMED -Duser.timezone=UTC -cp "$jar" \
    "$(dirname "$0")/JdbcProbe.java" "$@"
