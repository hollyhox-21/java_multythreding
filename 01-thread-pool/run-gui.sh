#!/usr/bin/env bash
# Сборка и запуск интерактивного GUI-стенда пула потоков (Swing).
set -euo pipefail
cd "$(dirname "$0")"

OUT=out
mkdir -p "$OUT"
echo ">>> compiling..."
javac -d "$OUT" $(find src -name '*.java')
echo ">>> launching GUI (ui.PoolGuiApp)"
java -cp "$OUT" ui.PoolGuiApp
