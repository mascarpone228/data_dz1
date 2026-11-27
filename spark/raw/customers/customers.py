# raw/customers - полный снимок
# where не нужен: справочник маленький, каждый раз читаем его целиком.
# partitionBy не нужен: даты загрузки у справочника нет, overwrite просто заменяет всю папку.
# Окно в 3 дня тут не нужно, потому что мы и так перечитываем всю таблицу,
# все изменения (даже старые) попадут в приёмник.
# sink_has_data не нужна: загрузка всегда полная, от того что лежало в приёмнике
# ничего не зависит. overwrite -> сколько раз ни запускай, результат один и тот же.

import os

from pyspark.sql import SparkSession


PG = dict(
    host='postgres',
    port=5432,
    dbname=os.environ.get('POSTGRES_DB'),
    user=os.environ.get('POSTGRES_USER'),
    password=os.environ.get('POSTGRES_PASSWORD'),
)

BUCKET = 'de-course'
CUSTOMERS_PATH = f"s3a://{BUCKET}/raw/customers"

spark = (
    SparkSession.builder
    .config("spark.hadoop.fs.s3a.endpoint", os.environ.get('MINIO_ENDPOINT'))
    .config("spark.hadoop.fs.s3a.access.key", os.environ.get('MINIO_ROOT_USER'))
    .config("spark.hadoop.fs.s3a.secret.key", os.environ.get('MINIO_ROOT_PASSWORD'))
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

jdbc = dict(
    url=f"jdbc:postgresql://{PG['host']}:{PG['port']}/{PG['dbname']}",
    user=PG['user'],
    password=PG['password'],
    driver='org.postgresql.Driver',
)

where = ""

query = f"""
    SELECT customer_id
         , registered_at
         , city
         , acquisition_channel
    FROM public.customers
    {where}
"""

df_customers = (
    spark.read.format("jdbc")
    .option("query", query)
    .options(**jdbc)
    .load()
)

(
    df_customers.write
    .format("parquet")
    .mode("overwrite")
    .save(CUSTOMERS_PATH)
)

print(f"Сохранено: {CUSTOMERS_PATH}, строк: {spark.read.parquet(CUSTOMERS_PATH).count()}")
