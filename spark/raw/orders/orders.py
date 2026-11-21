# Задача 1.2. raw/orders - инкремент по дате создания заказа.
#
# Данные в PostgreSQL могут меняться на глубину до 3 дней, поэтому при каждом запуске
# перечитывается окно [LOAD_DATE - 3 дня; LOAD_DATE) по order_created_at.
# Если приёмник пуст (первый запуск) - грузим таблицу целиком.
#
# Почему нужен partitionOverwriteMode=dynamic: в обычном (static) режиме
# mode("overwrite") удалил бы ВЕСЬ каталог raw/orders и оставил бы в нём только
# 3 дня из текущего окна - вся история пропала бы. В dynamic-режиме Spark
# перезаписывает только те партиции order_created_dt, которые есть в записываемом
# DataFrame (дни окна), а остальные не трогает. Повторный запуск с той же датой
# заменяет те же 3 партиции теми же данными - дубликатов нет, загрузка идемпотентна.

import argparse
import os
from datetime import datetime, timedelta

from pyspark.sql import functions as F
from pyspark.sql import SparkSession


PG = dict(
    host='postgres',
    port=5432,
    dbname=os.environ.get('POSTGRES_DB'),
    user=os.environ.get('POSTGRES_USER'),
    password=os.environ.get('POSTGRES_PASSWORD'),
)

BUCKET = 'de-course'
ORDERS_PATH = f"s3a://{BUCKET}/raw/orders"
DEPTH_DAYS = 3  # глубина, на которую могут меняться данные в источнике


def sink_has_data(spark: SparkSession, path: str) -> bool:
    """True, если в приёмнике уже есть данные."""
    try:
        return spark.read.parquet(path).limit(1).count() > 0
    except Exception:
        return False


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

jdbc = dict(
    url=f"jdbc:postgresql://{PG['host']}:{PG['port']}/{PG['dbname']}",
    user=PG['user'],
    password=PG['password'],
    driver='org.postgresql.Driver',
)

if sink_has_data(spark, ORDERS_PATH):
    print(f"Приёмник не пуст - инкремент [{start_date}; {load_date})")
    where = f"""
        WHERE order_created_at >= '{start_date}'::timestamp
          AND order_created_at <  '{load_date}'::timestamp
    """
else:
    print("Данных в приёмнике нет - полная загрузка таблицы")
    where = ""

# Фильтр выполняется на стороне PostgreSQL: Spark отправит query как подзапрос
query = f"""
    SELECT order_id
         , customer_id
         , order_created_at
         , status
         , total_amount
    FROM public.orders
    {where}
"""

df_orders = (
    spark.read.format("jdbc")
    .option("query", query)
    .options(**jdbc)
    .load()
)

# Партиционирование: order_created_dt = date(order_created_at)
df_orders = df_orders.withColumn("order_created_dt", F.to_date("order_created_at"))

# dynamic overwrite: перезаписываются только партиции окна, история не трогается
(
    df_orders.write
    .format("parquet")
    .mode("overwrite")
    .partitionBy("order_created_dt")
    .save(ORDERS_PATH)
)

print(f"Сохранено: {ORDERS_PATH}")
