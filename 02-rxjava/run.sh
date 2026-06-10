#!/usr/bin/env bash
# Сборка и запуск консольной демонстрации мини-RxJava.
set -euo pipefail
cd "$(dirname "$0")"

OUT=out
mkdir -p "$OUT"
echo ">>> compiling..."
javac -d "$OUT" $(find src -name '*.java')
echo ">>> running demo (Main)"
java -cp "$OUT" Main
