# Задача 1.1. raw/customers - полный снимок справочника клиентов.
#
# Почему без where: справочник маленький, дешевле каждый раз перечитать его целиком,
# чем отслеживать изменения. Полный снимок всегда консистентен с источником.
#
# Почему без partitionBy: у справочника нет "естественной" даты, по которой данные
# приходят порциями, а overwrite без partitionBy перезаписывает весь каталог целиком.
# Партиции дали бы только кучу мелких файлов и ничего не ускорили бы.
#
# Почему не применяется условие "данные меняются до 3 дней": окно нужно, когда мы
# перечитываем ЧАСТЬ данных и должны захватить все строки, которые ещё могли измениться.
# Здесь каждый запуск перечитывает ВСЮ таблицу, поэтому любые изменения (в том числе
# старше 3 дней: клиент сменил город, исправили канал привлечения) попадут в приёмник.
#
# Почему не нужна проверка sink_has_data: она выбирает между полной загрузкой и
# инкрементом. Инкремента здесь нет - загрузка всегда полная, и результат не зависит
# от того, что лежало в приёмнике до запуска. Поэтому скрипт идемпотентен при любом
# числе запусков: mode("overwrite") полностью заменяет прошлый снимок.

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

# where не нужен: справочник грузится полным снимком
where = ""

# Полный снимок всех колонок справочника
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

# Полная перезапись: overwrite без partitionBy
(
    df_customers.write
    .format("parquet")
    .mode("overwrite")
    .save(CUSTOMERS_PATH)
)

print(f"Сохранено: {CUSTOMERS_PATH}, строк: {spark.read.parquet(CUSTOMERS_PATH).count()}")
