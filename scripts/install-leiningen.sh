#!/usr/bin/env bash
set -euo pipefail

# Pin the stable launcher commit. Its embedded jar checksum is stale, so
# verify the current release asset digest explicitly before running it.
lein_version=2.13.1
launcher_commit=5590616f8b53e4cda4e9006012f373e5956df43f
launcher_sha256=ebe1a55e545ef48d83c465d5f4989f8765a7d57c901e8b7b939b33892256fb81
jar_sha256=2e4c36cbaef717d0fa589a1f95e4c526a1cb6c35b48dc92e6dbb30d6f8595b5c

launcher_path=${1:-"$HOME/lein"}
lein_dir=${LEIN_HOME:-"$HOME/.lein"}
jar_path="$lein_dir/self-installs/leiningen-$lein_version-standalone.jar"
mkdir -p "$(dirname "$launcher_path")" "$(dirname "$jar_path")"

launcher_tmp=$(mktemp "$(dirname "$launcher_path")/.lein.XXXXXXXX")
jar_tmp=$(mktemp "$(dirname "$jar_path")/.leiningen.XXXXXXXX")
trap 'rm -f "$launcher_tmp" "$jar_tmp"' EXIT

curl -fL --retry 5 --retry-all-errors --retry-delay 10 \
  "https://raw.githubusercontent.com/technomancy/leiningen/$launcher_commit/bin/lein" \
  -o "$launcher_tmp"
printf '%s  %s\n' "$launcher_sha256" "$launcher_tmp" | sha256sum -c -
chmod +x "$launcher_tmp"

if [[ ! -f "$jar_path" ]] || \
   ! printf '%s  %s\n' "$jar_sha256" "$jar_path" | sha256sum -c -; then
  curl -fL --retry 5 --retry-all-errors --retry-delay 10 \
    "https://github.com/technomancy/leiningen/releases/download/$lein_version/leiningen-$lein_version-standalone.jar" \
    -o "$jar_tmp"
  printf '%s  %s\n' "$jar_sha256" "$jar_tmp" | sha256sum -c -
  mv "$jar_tmp" "$jar_path"
fi

mv "$launcher_tmp" "$launcher_path"
