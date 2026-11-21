# Задача 2.2. stg_payments - очищенная модель платежей поверх raw/payments.
#
# SQL-эталон:
#   select payment_id, order_id, paid_at, payment_status, amount,
#          payment_status = 'success' and amount < 0 as is_refund
#   from payments
#
# is_refund - ОДНО boolean-условие из двух сравнений, соединённых через &
# (каждый операнд в скобках: в Python & сильнее ==).
#
# Читаем партиции окна [LOAD_DATE - 3 дня; LOAD_DATE) по paid_dt + всегда
# pending-платежи (paid_dt IS NULL -> __HIVE_DEFAULT_PARTITION__): их статус может
# смениться в любой момент. Запись - dynamic overwrite по paid_dt: перезаписываются
# дни окна и default-партиция, остальная история не трогается.

import argparse
import os
from datetime import datetime, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


BUCKET = 'de-course'
RAW_PAYMENTS_PATH = f"s3a://{BUCKET}/raw/payments"
STG_PAYMENTS_PATH = f"s3a://{BUCKET}/staging/stg_payments"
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

# source: raw/payments (партиционирован по paid_dt), partition pruning по окну.
# pending-платежи (paid_dt IS NULL) перечитываем ВСЕГДА
df_payments = (
    spark.read.parquet(RAW_PAYMENTS_PATH)
    .filter(
        ((F.col("paid_dt") >= start_date) & (F.col("paid_dt") < load_date))
        | F.col("paid_dt").isNull()
    )
)

df_stg_payments = (
    df_payments.select(
        F.col("payment_id"),
        F.col("order_id"),
        F.col("paid_at"),
        F.col("payment_status"),
        F.col("amount"),
        ((F.col("payment_status") == "success") & (F.col("amount") < 0)).alias("is_refund"),
    )
)

# Колонка партиционирования: paid_at IS NULL -> партиция __HIVE_DEFAULT_PARTITION__
df_stg_payments = df_stg_payments.withColumn("paid_dt", F.to_date("paid_at"))

# dynamic overwrite перезапишет только партиции окна (+ default-партицию)
(
    df_stg_payments.write
    .format("parquet")
    .mode("overwrite")
    .partitionBy("paid_dt")
    .save(STG_PAYMENTS_PATH)
)

print(f"Сохранено: {STG_PAYMENTS_PATH}")
