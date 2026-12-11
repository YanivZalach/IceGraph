#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
BUNDLE="$ROOT/build/dist/IceGraph"
APP_DIR="$ROOT/build/IceGraph.AppDir"
OUTPUT="$1"
APPIMAGETOOL="$2"

rm -rf "$APP_DIR"
mkdir -p "$APP_DIR/usr/bin"
cp -a "$BUNDLE/." "$APP_DIR/usr/bin/"
cp "$ROOT/packaging/linux/AppRun" "$APP_DIR/AppRun"
cp "$ROOT/packaging/linux/icegraph.desktop" "$APP_DIR/icegraph.desktop"
cp "$ROOT/images/icegraph.png" "$APP_DIR/icegraph.png"

ARCH=x86_64 "$APPIMAGETOOL" --no-appstream "$APP_DIR" "$OUTPUT"
