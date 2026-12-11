#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
OUTPUT="$1"

hdiutil create -volname IceGraph -srcfolder "$ROOT/build/dist/IceGraph.app" -ov -format UDZO "$OUTPUT"
