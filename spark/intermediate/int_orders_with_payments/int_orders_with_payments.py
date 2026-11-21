# Задача 2.3. int_orders_with_payments - заказы, обогащённые сводкой платежей.
#
# Воспроизводим SQL с двумя CTE:
#   order_payments - агрегация stg_payments до уровня заказа (group by order_id),
#   итог           - stg_orders LEFT JOIN order_payments по order_id.
#
# Соответствие конструкций:
#   count(*) filter (where c)       -> F.count(F.when(c, 1))         (count не считает NULL)
#   sum(x) / min(x) filter (where c) -> F.sum / F.min(F.when(c, F.col("x")))
#   coalesce(x, 0)                   -> F.coalesce(x, F.lit(0))
#
# refunded_amount: в SQL стоит -sum(amount) filter (where is_refund) - минус применяется
# к СУММЕ после агрегации. Пишем -F.sum(...) (а не F.sum(-amount)): для чисел результат
# совпадает, но так запись буквально повторяет SQL. Если у заказа нет возвратов,
# sum(...) = NULL, -NULL = NULL, и coalesce превращает это в 0.
#
# Источники читаем только за окно [LOAD_DATE - 3 дня; LOAD_DATE):
#   stg_orders   - по партициям order_date,
#   stg_payments - по партициям paid_dt + всегда pending (paid_dt IS NULL).
# Запись - dynamic overwrite по order_date (перезаписываются только дни окна).

import argparse
import os
from datetime import datetime, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


BUCKET = 'de-course'
STG_ORDERS_PATH = f"s3a://{BUCKET}/staging/stg_orders"
STG_PAYMENTS_PATH = f"s3a://{BUCKET}/staging/stg_payments"
INT_ORDERS_WITH_PAYMENTS_PATH = f"s3a://{BUCKET}/intermediate/int_orders_with_payments"
DEPTH_DAYS = 3


spark = (
    SparkSession.builder
    .config("spark.hadoop.fs.s3a.endpoint", os.environ.get('MINIO_ENDPOINT'))
    .config("spark.hadoop.fs.s3a.access.key", os.environ.get('MINIO_ROOT_USER'))
    .config("spark.hadoop.fs.s3a.secret.key", os.environ.get('MINIO_ROOT_PASSWORD'))
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.sql.sources.partitionOverwriteMode", "dynamic")  # перезапись только затронутых партиций
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

parser = argparse.ArgumentParser()
parser.add_argument("--load-date", required=True, help="Дата запуска загрузки, ГГГГ-ММ-ДД")
args = parser.parse_args()

load_date = datetime.strptime(args.load_date, "%Y-%m-%d").date()
start_date = load_date - timedelta(days=DEPTH_DAYS)

# ---- CTE orders: stg_orders за окно (partition pruning по order_date)
df_orders = (
    spark.read.parquet(STG_ORDERS_PATH)
    .filter((F.col("order_date") >= start_date) & (F.col("order_date") < load_date))
)

# ---- CTE payments: stg_payments за окно + все pending
df_payments = (
    spark.read.parquet(STG_PAYMENTS_PATH)
    .filter(
        ((F.col("paid_dt") >= start_date) & (F.col("paid_dt") < load_date))
        | F.col("paid_dt").isNull()
    )
)

# ---- CTE order_payments: агрегация платежей до уровня заказа
is_success = F.col("payment_status") == "success"
is_successful_payment = is_success & (~F.col("is_refund"))  # success and not is_refund

df_order_payments = (
    df_payments
    .groupBy("order_id")
    .agg(
        F.count(F.when(is_successful_payment, 1)).alias("successful_payments_count"),
        F.coalesce(F.sum(F.when(is_successful_payment, F.col("amount"))), F.lit(0)).alias("paid_amount"),
        # минус ПОСЛЕ агрегации, как -sum(...) в SQL
        F.coalesce(-F.sum(F.when(F.col("is_refund"), F.col("amount"))), F.lit(0)).alias("refunded_amount"),
        F.min(F.when(is_successful_payment, F.col("paid_at"))).alias("first_paid_at"),
        F.count(F.when(is_success, 1)).alias("success_operations_count"),
        F.count(F.when(F.col("payment_status") == "failed", 1)).alias("failed_operations_count"),
        F.count(F.when(F.col("payment_status") == "pending", 1)).alias("pending_operations_count"),
    )
)

# ---- итог: orders LEFT JOIN order_payments - заказы без платежей остаются,
# счётчики и суммы -> 0 через coalesce, first_paid_at остаётся NULL
successful_cnt = F.coalesce(F.col("p.successful_payments_count"), F.lit(0))
paid_amount = F.coalesce(F.col("p.paid_amount"), F.lit(0))
refunded_amount = F.coalesce(F.col("p.refunded_amount"), F.lit(0))

df_int_orders_with_payments = (
    df_orders.alias("o")
    .join(df_order_payments.alias("p"), on="order_id", how="left")
    .select(
        F.col("order_id"),
        F.col("o.customer_id"),
        F.col("o.ordered_at"),
        F.col("o.order_date"),
        F.col("o.order_status"),
        F.col("o.order_amount"),
        F.col("o.is_test_order"),
        successful_cnt.alias("successful_payments_count"),
        paid_amount.alias("paid_amount"),
        refunded_amount.alias("refunded_amount"),
        (paid_amount - refunded_amount).alias("net_paid_amount"),
        F.col("p.first_paid_at"),
        ((F.col("o.order_status") == "paid") & (successful_cnt > 0)).alias("is_confirmed"),
        F.coalesce(F.col("p.success_operations_count"), F.lit(0)).alias("success_operations_count"),
        F.coalesce(F.col("p.failed_operations_count"), F.lit(0)).alias("failed_operations_count"),
        F.coalesce(F.col("p.pending_operations_count"), F.lit(0)).alias("pending_operations_count"),
    )
)

# dynamic overwrite перезапишет только партиции order_date из окна
(
    df_int_orders_with_payments.write
    .format("parquet")
    .mode("overwrite")
    .partitionBy("order_date")
    .save(INT_ORDERS_WITH_PAYMENTS_PATH)
)

print(f"Сохранено: {INT_ORDERS_WITH_PAYMENTS_PATH}")
