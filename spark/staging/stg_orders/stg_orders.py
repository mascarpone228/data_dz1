# Задача 2.1. stg_orders - очищенная модель заказов поверх raw/orders.
#
# SQL-эталон:
#   select order_id, customer_id,
#          order_created_at       as ordered_at,
#          order_created_at::date as order_date,
#          status                 as order_status,
#          total_amount           as order_amount,
#          status = 'test'        as is_test_order
#   from orders
#
# Читаем только партиции окна [LOAD_DATE - 3 дня; LOAD_DATE) - фильтр по колонке
# партиционирования order_created_dt даёт partition pruning (Spark не открывает
# остальные каталоги). Запись - dynamic overwrite по order_date: перезаписываются
# только дни окна, повторный запуск идемпотентен.

import argparse
import os
from datetime import datetime, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


BUCKET = 'de-course'
RAW_ORDERS_PATH = f"s3a://{BUCKET}/raw/orders"
STG_ORDERS_PATH = f"s3a://{BUCKET}/staging/stg_orders"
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

# source: raw/orders (партиционирован по order_created_dt), partition pruning по окну
df_orders = (
    spark.read.parquet(RAW_ORDERS_PATH)
    .filter((F.col("order_created_dt") >= start_date) & (F.col("order_created_dt") < load_date))
)

df_stg_orders = (
    df_orders
    .select(
        F.col("order_id"),
        F.col("customer_id"),
        F.col("order_created_at").cast("timestamp").alias("ordered_at"),
        F.to_date("order_created_at").alias("order_date"),
        F.col("status").alias("order_status"),
        F.col("total_amount").alias("order_amount"),
        (F.col("status") == "test").alias("is_test_order"),
    )
)

# dynamic overwrite перезапишет только партиции текущего окна - идемпотентно
(
    df_stg_orders.write
    .format("parquet")
    .mode("overwrite")
    .partitionBy("order_date")
    .save(STG_ORDERS_PATH)
)

print(f"Сохранено: {STG_ORDERS_PATH}")
