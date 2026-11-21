# Задача 1.5. raw/products - полный снимок справочника товаров.
#
# Справочник маленький: каждый запуск перечитывает его целиком и полностью
# перезаписывает приёмник (overwrite без partitionBy). where и sink_has_data не нужны,
# окно "3 дня" не применяется - полный снимок и так захватывает все изменения.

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
PRODUCTS_PATH = f"s3a://{BUCKET}/raw/products"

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

# Полный снимок всех колонок, без where
query = """
    SELECT product_id
         , category
         , brand
         , product_name
    FROM public.products
"""

df_products = (
    spark.read.format("jdbc")
    .option("query", query)
    .options(**jdbc)
    .load()
)

# Полная перезапись: overwrite без partitionBy
(
    df_products.write
    .format("parquet")
    .mode("overwrite")
    .save(PRODUCTS_PATH)
)

print(f"Сохранено: {PRODUCTS_PATH}, строк: {spark.read.parquet(PRODUCTS_PATH).count()}")
