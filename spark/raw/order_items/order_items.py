# Задача 1.5. raw/order_items - полный снимок позиций заказов.
#
# Почему здесь невозможна инкрементальная загрузка по окну: в order_items нет ни одной
# колонки с датой (ни даты создания, ни updated_at). Окно [LOAD_DATE - 3 дня; LOAD_DATE)
# строить не по чему - по самой таблице нельзя понять, какие строки появились или
# изменились за последние дни. Поэтому таблица перечитывается целиком и полностью
# перезаписывает приёмник (overwrite без partitionBy): так в приёмник гарантированно
# попадают и новые позиции, и изменения количества/цены/скидки в старых заказах,
# и удаления. Партиционировать тоже не по чему, а для полного снимка это и не нужно.
#
# (Можно было бы взять дату из orders через JOIN по order_id, но изменение позиции
# не меняет дату заказа - правка старого заказа всё равно прошла бы мимо окна.)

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
ORDER_ITEMS_PATH = f"s3a://{BUCKET}/raw/order_items"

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
    SELECT order_id
         , product_id
         , quantity
         , unit_price
         , discount_amount
    FROM public.order_items
"""

df_order_items = (
    spark.read.format("jdbc")
    .option("query", query)
    .options(**jdbc)
    .load()
)

# Полная перезапись: overwrite без partitionBy
(
    df_order_items.write
    .format("parquet")
    .mode("overwrite")
    .save(ORDER_ITEMS_PATH)
)

print(f"Сохранено: {ORDER_ITEMS_PATH}, строк: {spark.read.parquet(ORDER_ITEMS_PATH).count()}")
