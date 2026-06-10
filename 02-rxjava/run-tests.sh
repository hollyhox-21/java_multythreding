#!/usr/bin/env bash
# Сборка и запуск JUnit 5 тестов (через vendored standalone jar, без системы сборки).
set -euo pipefail
cd "$(dirname "$0")"

JUNIT=lib/junit-platform-console-standalone-1.11.3.jar
OUT=out

mkdir -p "$OUT"
echo ">>> compiling main sources..."
javac -d "$OUT" $(find src -name '*.java')
echo ">>> compiling test sources..."
javac -cp "$OUT:$JUNIT" -d "$OUT" $(find test -name '*.java')
echo ">>> running tests..."
java -jar "$JUNIT" execute --class-path "$OUT" --scan-classpath --details=tree
