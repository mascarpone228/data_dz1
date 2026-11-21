# Задача 2.4. fct_orders - витрина заказов для аналитиков, без тестовых заказов.
#
# SQL-эталон:
#   select order_id, customer_id, order_date, ordered_at, order_status, order_amount,
#          paid_amount, refunded_amount, net_paid_amount, successful_payments_count,
#          first_paid_at, is_confirmed
#   from int_orders_with_payments
#   where not is_test_order
#
# Фильтр ставим ДО select: результат тот же, но в проекцию идёт меньше строк.
# Источник читаем за окно [LOAD_DATE - 3 дня; LOAD_DATE) по партициям order_date,
# пишем с тем же партиционированием по order_date (dynamic overwrite).

import argparse
import os
from datetime import datetime, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


BUCKET = 'de-course'
INT_ORDERS_WITH_PAYMENTS_PATH = f"s3a://{BUCKET}/intermediate/int_orders_with_payments"
FCT_ORDERS_PATH = f"s3a://{BUCKET}/marts/fct_orders"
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

# source: int_orders_with_payments за окно (partition pruning по order_date)
df_int = (
    spark.read.parquet(INT_ORDERS_WITH_PAYMENTS_PATH)
    .filter((F.col("order_date") >= start_date) & (F.col("order_date") < load_date))
)

df_fct_orders = (
    df_int
    .filter(~F.col("is_test_order"))  # where not is_test_order - до select, дешевле
    .select(
        F.col("order_id"),
        F.col("customer_id"),
        F.col("order_date"),
        F.col("ordered_at"),
        F.col("order_status"),
        F.col("order_amount"),
        F.col("paid_amount"),
        F.col("refunded_amount"),
        F.col("net_paid_amount"),
        F.col("successful_payments_count"),
        F.col("first_paid_at"),
        F.col("is_confirmed"),
    )
)

# партиционирование по order_date наследуется от источника
(
    df_fct_orders.write
    .format("parquet")
    .mode("overwrite")
    .partitionBy("order_date")
    .save(FCT_ORDERS_PATH)
)

print(f"Сохранено: {FCT_ORDERS_PATH}")
