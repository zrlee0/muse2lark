#!/usr/bin/env bash
# Start muse2lark in the foreground (used by systemd and manual runs).
set -euo pipefail
cd "$(dirname "$0")/.."
export PYTHONPATH=src
export MUSE2LARK_DATA_DIR="${MUSE2LARK_DATA_DIR:-./data}"
export MUSE2LARK_HOST="${MUSE2LARK_HOST:-127.0.0.1}"
export MUSE2LARK_PORT="${MUSE2LARK_PORT:-18610}"
export MUSE2LARK_ENGINE_MODE="${MUSE2LARK_ENGINE_MODE:-mock}"
exec python3 -m muse2lark.main serve
