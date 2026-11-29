#!/usr/bin/env bash
# Assert a release tag matches the packaged version (vX.Y.Z == vgi_kalshi/__init__.py
# __version__). Called with the tag as $1. The version lives in __init__.py, not
# pyproject.toml (`dynamic = ["version"]` + [tool.hatch.version]).
set -euo pipefail

tag="${1:?usage: check-version.sh <tag>}"
want="${tag#v}"
have="$(sed -nE 's/^__version__ = "([^"]+)".*/\1/p' vgi_kalshi/__init__.py)"

if [ -z "$have" ]; then
  echo "Could not read __version__ from vgi_kalshi/__init__.py" >&2
  exit 1
fi
if [ "$want" != "$have" ]; then
  echo "Version mismatch: tag ${tag} (-> ${want}) != vgi_kalshi/__init__.py ${have}" >&2
  exit 1
fi
echo "Version OK: vgi_kalshi/__init__.py ${have} matches tag ${tag}"
