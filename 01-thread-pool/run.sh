#!/usr/bin/env bash
# Сборка и запуск демо-программы пула потоков.
# Использование:
#   ./run.sh            # прогнать все сценарии
#   ./run.sh demo       # только базовый сценарий
#   ./run.sh overload   # перегрузка / политика отказа
#   ./run.sh future     # submit/Future/CompletableFuture
#   ./run.sh idle       # idle-таймаут
#   ./run.sh shutdownNow
#   ./run.sh bench      # микро-бенчмарк
set -euo pipefail
cd "$(dirname "$0")"

OUT=out
mkdir -p "$OUT"
echo ">>> compiling..."
javac -d "$OUT" $(find src -name '*.java')
echo ">>> running (scenario: ${1:-all})"
java -cp "$OUT" Main "${1:-all}"
