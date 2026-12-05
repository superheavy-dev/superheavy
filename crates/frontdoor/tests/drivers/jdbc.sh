#!/bin/sh
# Runs JdbcProbe.java with Snowflake's JDBC driver against a front door at <host> <port>.
# Started by the drivers test in crates/frontdoor/tests/drivers.rs. Downloads the driver from
# Maven Central once into ${XDG_CACHE_HOME:-$HOME/.cache}/superheavy-drivers and checks its
# SHA-256. Needs Java 17 or later, from JAVA_HOME or on PATH.
set -eu
version=4.4.1
sha256=cb225d78ac10336669797dfef8588cffb7e3dae689f14120935831b1f6ba2709
cache="${XDG_CACHE_HOME:-$HOME/.cache}/superheavy-drivers"
jar="$cache/snowflake-jdbc-$version.jar"
if [ ! -f "$jar" ]; then
    mkdir -p "$cache"
    part="$(mktemp "$jar.XXXXXX")"
    curl -fsSL --retry 3 -o "$part" \
        "https://repo1.maven.org/maven2/net/snowflake/snowflake-jdbc/$version/snowflake-jdbc-$version.jar"
    mv -f "$part" "$jar"
fi
if command -v sha256sum >/dev/null; then
    echo "$sha256  $jar" | sha256sum -c --quiet -
else
    echo "$sha256  $jar" | shasum -a 256 -c --quiet -
fi
java="${JAVA_HOME:+$JAVA_HOME/bin/}java"
# Snowflake's JDBC driver reads Arrow results through Apache Arrow, which needs java.nio opened
# on Java 17 and later.
exec "$java" --add-opens=java.base/java.nio=ALL-UNNAMED -Duser.timezone=UTC -cp "$jar" \
    "$(dirname "$0")/JdbcProbe.java" "$@"
