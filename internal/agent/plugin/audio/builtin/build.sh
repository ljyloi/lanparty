#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

clang \
  --target=wasm32 \
  -O2 \
  -nostdlib \
  -Wl,--no-entry \
  -Wl,--export-dynamic \
  -o "${SCRIPT_DIR}/pitch_shift.wasm" \
  "${SCRIPT_DIR}/pitch_shift.c"

chmod 644 "${SCRIPT_DIR}/pitch_shift.wasm"
ls -lh "${SCRIPT_DIR}/pitch_shift.wasm"
