#!/usr/bin/env bash
set -euo pipefail

mkdir -p "$1"
curl --fail --silent --show-error --location --retry 3 --max-time 120 \
  https://github.com/bufbuild/buf/releases/download/v1.55.1/buf-Linux-x86_64 \
  --output "$1/buf"
printf '%s  %s\n' 70d46fbf2e1df60b250d0954a2c6ef2cb57baa936b197a55a9c1b8de89d95c1d "$1/buf" | sha256sum --check
chmod 0755 "$1/buf"
