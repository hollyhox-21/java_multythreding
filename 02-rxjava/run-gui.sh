#!/usr/bin/env bash
# Сборка и запуск интерактивного GUI-стенда мини-RxJava (Swing).
set -euo pipefail
cd "$(dirname "$0")"

OUT=out
mkdir -p "$OUT"
echo ">>> compiling..."
javac -d "$OUT" $(find src -name '*.java')
echo ">>> launching GUI (ui.RxGuiApp)"
java -cp "$OUT" ui.RxGuiApp
