#!/bin/sh
# usage: chart.sh <version> <commit time in seconds since the epoch> <output directory>
#
# Writes <output directory>/superheavy-<version>.tgz. Every file in it, and the archive itself,
# carries the commit time, so packaging the same commit again gives the same bytes and helm push
# gives the same manifest: helm takes the archive's mtime for the org.opencontainers.image.created
# annotation.
set -eu

version="$1"
stamp="$(date -u -d "@$2" +%Y%m%d%H%M.%S)"
out="$3"

find deploy/helm/superheavy -type f -exec touch -t "$stamp" {} +
mkdir -p "$out"
helm package deploy/helm/superheavy --version "$version" --app-version "$version" -d "$out"
touch -t "$stamp" "$out/superheavy-$version.tgz"
