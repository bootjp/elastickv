#!/usr/bin/env bash
set -euo pipefail

target="${1:?usage: install-leiningen.sh TARGET}"
# The moving stable launcher reported 2.13.1 with the 2.12.0 JAR checksum.
# Pin a matching official launcher/release; its self-install verifies the JAR.
commit=40227328d4a9c8945362d6d626d19c2449175df6
checksum=f8e1266c0c78c08bd4af6e111889ecc316c9dd56d1e8645bbee6c1703d351bc3
download="$(mktemp)"
trap 'rm -f "$download"' EXIT
curl --fail --location --retry 5 --retry-all-errors --retry-delay 10 \
    "https://raw.githubusercontent.com/technomancy/leiningen/$commit/bin/lein" --output "$download"
if command -v sha256sum >/dev/null; then
    printf '%s  %s\n' "$checksum" "$download" | sha256sum --check -
else
    printf '%s  %s\n' "$checksum" "$download" | shasum -a 256 --check -
fi
chmod 700 "$download"
mkdir -p "$(dirname "$target")"
mv "$download" "$target"
for attempt in 1 2 3 4; do
    if "$target" version; then exit 0; fi
    if ((attempt == 4)); then exit 1; fi
    sleep "$((attempt * 15))"
done
