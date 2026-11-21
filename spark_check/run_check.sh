#!/usr/bin/env bash
# Оркестратор пайплайна за одну дату: raw -> staging -> intermediate -> marts.
# Каждый этап: spark-submit лоадера, затем автопроверка (check.py) с записью в лог.
#
# Использование (внутри ubuntu-vm, где доступен spark-submit и переменные MINIO_*/POSTGRES_*):
#   cd /home/student/study/store_hse/spark_check
#   bash run_check.sh --load-date 2026-03-05 [--log-file checks.log]
#
# С локальной машины:
#   docker exec ubuntu-vm bash -c '
#     cd /home/student/study/store_hse/spark_check && bash run_check.sh --load-date 2026-03-05 --log-file checks.log'
#
# Лог общий (checks.log, JSONL от check.py + текстовые строки шагов); записи различаются по run_id и load_date.

set -u  # без -e: падение одного шага логируем и идём дальше, итог - в коде возврата

CHECK_DIR="$(cd "$(dirname "$0")" && pwd)"
BASE_DIR="$(dirname "$CHECK_DIR")"
SPARK_ROOT="$BASE_DIR/spark"
LOAD_DATE=""
LOG_FILE="$CHECK_DIR/checks.log"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --load-date)  LOAD_DATE="$2"; shift 2 ;;
    --log-file)   LOG_FILE="$2";  shift 2 ;;
    *) echo "Неизвестный аргумент: $1"; exit 2 ;;
  esac
done

[[ -z "$LOAD_DATE" ]] && { echo "Обязателен --load-date ГГГГ-ММ-ДД"; exit 2; }
[[ "$LOAD_DATE" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || { echo "Неверный формат --load-date: $LOAD_DATE"; exit 2; }

# относительный путь к логу - от текущей папки (шаги делают cd, поэтому приводим к абсолютному)
[[ "$LOG_FILE" = /* ]] || LOG_FILE="$PWD/$LOG_FILE"

RUN_ID="${RUN_ID:-$(date +%Y%m%d_%H%M%S)_$$}"
CHECKS_PY="$CHECK_DIR/check.py"
SPARK_SUBMIT="$(command -v spark-submit || echo /opt/spark/bin/spark-submit)"

log()   { echo "[$(date '+%F %T')] run_id=$RUN_ID load_date=$LOAD_DATE $*" | tee -a "$LOG_FILE"; }
logsep(){ log "------------------------------------------------------------"; }

# Запуск проверки. Возвращает 0/1 по статусу.
run_check() {
  local check="$1"
  "$SPARK_SUBMIT" \
    --master spark://spark-master:7077 \
    --name "check-$check" \
    --deploy-mode client \
    --conf spark.executor.instances=1 \
    --conf spark.executor.cores=1 \
    --conf spark.executor.memory=1g \
    --conf spark.driver.memory=1g \
    --conf spark.dynamicAllocation.enabled=false \
    "$CHECKS_PY" --check "$check" --load-date "$LOAD_DATE" --log-file "$LOG_FILE" --run-id "$RUN_ID"
}

# Запуск лоадера: run_step <имя> <dir> <sh> [args...]
FAILED=0
run_step() {
  local name="$1" dir="$2" sh="$3" rc; shift 3
  logsep
  log "STEP $name: запуск $dir/$sh $*"
  (cd "$SPARK_ROOT/$dir" && bash "$sh" "$@")
  rc=$?
  if [[ $rc -eq 0 ]]; then
    log "STEP $name: загрузка OK"
    if run_check "$name"; then
      log "STEP $name: проверка PASSED"
    else
      log "STEP $name: проверка FAILED - см. запись check=$name в логе"
      FAILED=1
    fi
  else
    log "STEP $name: загрузка FAILED (код $rc)"
    echo "{\"ts\":\"$(date '+%FT%T')\",\"run_id\":\"$RUN_ID\",\"load_date\":\"$LOAD_DATE\",\"check\":\"$name\",\"status\":\"ERROR\",\"message\":\"загрузка $sh завершилась с ошибкой (код $rc)\"}" >> "$LOG_FILE"
    FAILED=1
  fi
}

log "CHECKS START log=$LOG_FILE"

# ---------- RAW ----------
logsep; log "LAYER: RAW"
run_step raw_customers            raw/customers            customers.sh
run_step raw_orders               raw/orders               orders.sh            --load-date "$LOAD_DATE"
run_step raw_payments             raw/payments             payments.sh          --load-date "$LOAD_DATE"
run_step raw_events               raw/events               events.sh            --load-date "$LOAD_DATE"
run_step raw_products             raw/products             products.sh
run_step raw_product_categories   raw/product_categories   product_categories.sh
run_step raw_order_items          raw/order_items          order_items.sh

# ---------- STAGING ----------
logsep; log "LAYER: STAGING"
run_step stg_orders               staging/stg_orders       stg_orders.sh        --load-date "$LOAD_DATE"
run_step stg_payments             staging/stg_payments     stg_payments.sh      --load-date "$LOAD_DATE"

# ---------- INTERMEDIATE ----------
logsep; log "LAYER: INTERMEDIATE"
run_step int_orders_with_payments intermediate/int_orders_with_payments int_orders_with_payments.sh --load-date "$LOAD_DATE"

# ---------- MARTS ----------
logsep; log "LAYER: MARTS"
run_step fct_orders               marts/fct_orders         fct_orders.sh        --load-date "$LOAD_DATE"

logsep
if [[ "$FAILED" -eq 0 ]]; then
  log "CHECKS FINISHED: все проверки пройдены"
else
  log "CHECKS FINISHED: есть FAIL - см. $LOG_FILE"
fi
exit $FAILED
