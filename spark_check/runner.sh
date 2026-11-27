#!/usr/bin/env bash
# Прогоняет run_check.sh за несколько дат по очереди.
#
# Использование:
#   bash runner.sh                     # 2026-03-05, затем 2026-03-06
#   bash runner.sh 2026-03-05 [2026-03-06 ...]
#
# Лог общий: checks.log (записи различаются по run_id и load_date).

CONTAINER_DIR="/home/student/study/store_hse/spark_check"
CHECK_DIR="$(cd "$(dirname "$0")" && pwd)"

DATES=("$@")
if [[ ${#DATES[@]} -eq 0 ]]; then
  DATES=(2026-03-05 2026-03-06)
fi

# внутри ubuntu-vm запускаем напрямую, с хоста - через docker exec
run_one() {
  local d="$1"
  if command -v spark-submit >/dev/null 2>&1 || [[ -x /opt/spark/bin/spark-submit ]]; then
    (cd "$CHECK_DIR" && bash run_check.sh --load-date "$d" --log-file "$CHECK_DIR/checks.log")
  else
    docker exec ubuntu-vm bash -c \
      "cd $CONTAINER_DIR && bash run_check.sh --load-date $d --log-file $CONTAINER_DIR/checks.log"
  fi
}

FAILED_DATES=()
for LOAD_DATE in "${DATES[@]}"; do
  echo "=== RUNNER: запуск пайплайна за $LOAD_DATE ==="
  if run_one "$LOAD_DATE"; then
    echo "=== RUNNER: $LOAD_DATE - все проверки пройдены ==="
  else
    echo "=== RUNNER: $LOAD_DATE - есть FAIL, см. checks.log ==="
    FAILED_DATES+=("$LOAD_DATE")
  fi
done

if [[ ${#FAILED_DATES[@]} -eq 0 ]]; then
  echo "RUNNER FINISHED: все прогоны (${DATES[*]}) успешно завершены"
  exit 0
else
  echo "RUNNER FINISHED: проблемные прогоны: ${FAILED_DATES[*]}"
  exit 1
fi
