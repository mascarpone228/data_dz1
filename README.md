# store_hse — витрины интернет-магазина в Greenplum

**Команда:** Екатерина Осташевич, Кийло Андрей

Аналитический слой по схеме «звезда»: dbt читает сырые таблицы магазина из схемы `raw` в Greenplum (база `dwh`) и строит слои `analytics_staging` → `analytics_intermediate` → `analytics_marts`.

## Как запустить

```bash
docker compose down -v && docker compose up -d
docker compose logs loader              
docker compose run --rm dbt build    
```

Документация и граф зависимостей:

```bash
docker compose run --rm dbt docs generate
docker compose run --rm --service-ports dbt docs serve --host 0.0.0.0 --port 8080 --no-browser
```

Затем открыть http://localhost:8080.

## Модель данных

### ER-диаграмма звезды

```mermaid
erDiagram
    dim_customers ||--o{ fct_orders : "customer_id"
    dim_customers ||--o{ fct_order_items : "customer_id"
    dim_dates ||--o{ fct_orders : "order_date"
    dim_dates ||--o{ fct_order_items : "order_date"
    dim_products ||--o{ fct_order_items : "product_id"
    fct_orders ||--|{ fct_order_items : "order_id"

    fct_orders {
        int order_id PK
        int customer_id FK
        date order_date FK
        text order_status
        numeric order_amount
        int items_count
        numeric paid_amount
        numeric refunded_amount
        numeric net_paid_amount
        boolean is_confirmed
    }
    fct_order_items {
        text order_item_id PK
        int order_id FK
        int product_id FK
        int customer_id FK
        date order_date FK
        int quantity
        numeric unit_price
        numeric discount_amount
        numeric line_amount
        boolean is_confirmed
    }
    dim_customers {
        int customer_id PK
        text city
        text acquisition_channel
        int first_confirmed_order_id
        timestamp first_confirmed_at
        int confirmed_orders_count
        numeric confirmed_revenue
        boolean is_buyer
    }
    dim_products {
        int product_id PK
        text product_name
        text brand
        text category_name
        text parent_category_name
        text root_category_name
    }
    dim_dates {
        date date_day PK
        int year
        int quarter
        int month
        int day_of_week
        boolean is_weekend
    }
```

### Витрины

| Витрина | Зернистость | На какой вопрос отвечает |
|---|---|---|
| `fct_orders` | один заказ | выручка и средний чек по месяцам и городам, доля оплаченных заказов |
| `fct_order_items` | один товар в заказе | выручка по категориям и брендам, какие бренды чаще возвращают |
| `dim_customers` | один клиент, включая не купивших | доля покупателей по каналам привлечения, первая покупка, выручка клиента |
| `dim_products` | один товар | группировка по бренду и любому уровню дерева категорий |
| `dim_dates` | один день | группировка по году, кварталу, месяцу, дню недели, выходным |

Подтверждённая покупка — заказ со статусом `paid` и хотя бы одной успешной оплатой; возврат оплатой не считается. Определение лежит в doc-блоке `confirmed_order` (`models/docs.md`).

### Хранение в Greenplum

| Витрина | Хранение | Почему |
|---|---|---|
| `fct_orders` | `distributed by (order_id)` | Самый частый JOIN — с позициями по `order_id`. Так же распределены `raw.orders`, `raw.order_items`, `raw.payments`, поэтому сборка и соединения идут внутри сегмента, без пересылки строк. Значения `order_id` уникальны — строки ложатся по сегментам равномерно |
| `fct_order_items` | `distributed by (order_id)`, колоночная append-optimized | Ключ тот же, что у `fct_orders`: строки одного заказа лежат на одном сегменте с самим заказом, JOIN идёт локально. Если распределить по `order_item_id`, при каждом JOIN с `fct_orders` Greenplum пересылал бы строки между сегментами (Redistribute Motion). Это самый широкий факт, а отчёты читают из него 2–3 колонки (сумма, товар, дата) — колоночное хранение читает с диска только их и лучше сжимается |
| `dim_customers` | `distributed replicated` | 40 строк. Копия на каждом сегменте: JOIN с фактами по `customer_id` без пересылки. Если клиентов станут миллионы — перейти на `distributed by (customer_id)` |
| `dim_products` | `distributed replicated` | 13 строк, справочник, с ним соединяется каждая позиция |
| `dim_dates` | `distributed replicated` | 133 строки, с календарём соединяются оба факта |

Почему не `order_status`: у него всего 4 значения, значит заняты максимум 4 сегмента, а почти все заказы — `paid`, поэтому один сегмент делал бы почти всю работу (перекос данных).

Проверка:

```sql
select c.relname, pg_get_table_distributedby(c.oid) as distribution, am.amname as storage
from pg_class c
join pg_namespace n on n.oid = c.relnamespace
left join pg_am am on am.oid = c.relam
where n.nspname = 'analytics_marts' and c.relkind = 'r';
```

### Граф зависимостей (lineage)

![Граф зависимостей dbt](docs/lineage.png)

## Инкрементальная модель `fct_order_items`

Модель `materialized='incremental'` с `unique_key='order_item_id'`. Первый запуск строит таблицу целиком. При следующих запусках берутся только позиции заказов, у которых `ordered_at` больше максимального в уже собранной таблице; совпавшие по `order_item_id` строки удаляются и вставляются заново (delete+insert).

Что такая модель пропустит:

- **изменения старых заказов**: заказ перешёл из `paid` в `returned`, пришла поздняя оплата или возврат — у уже загруженных позиций останутся старые `order_status` и `is_confirmed`;
- **изменения позиций старых заказов**: поменялись количество, цена или скидка;
- **опоздавшие заказы**: заказ попал в источник позже, но с `order_created_at` раньше уже загруженного максимума;
- **удаления в источнике** и заказы, которые позже пометили тестовыми — их строки останутся в витрине.

Что делать: периодически пересобирать модель целиком (`dbt build --full-refresh -s fct_order_items`) или брать новые строки с запасом по времени, например `ordered_at > max(ordered_at) - interval '3 days'` — повторы не задвоятся благодаря `unique_key`.

## Тесты

- generic: `unique` и `not_null` на ключи всех моделей staging и marts, `relationships` от внешних ключей фактов к измерениям, `accepted_values` на статусы заказа и платежа;
- свой generic-тест `non_negative` (`tests/generic/non_negative.sql`) — на суммы и количества в фактах и `dim_customers`;
- singular-тесты в `tests/`:

| Тест | Что проверяет |
|---|---|
| `assert_order_amount_equals_items_sum` | сумма заказа = сумма `line_amount` его позиций |
| `assert_confirmed_revenue_matches_source` | число и сумма подтверждённых покупок совпадают с подсчётом прямо по `source('shop', ...)` |
| `assert_returned_orders_fully_refunded` | по возвращённому заказу `net_paid_amount = 0` |
| `assert_confirmed_orders_not_overcharged` | подтверждённому заказу не списали больше его суммы (`severity: warn`) |
| `assert_first_purchase_not_before_registration` | первая покупка не раньше регистрации |
| `assert_refunds_only_for_returned_orders` | возврат есть только у заказов `returned` |

### Найденная проблема

`assert_confirmed_orders_not_overcharged` даёт `WARN` на заказ **113**: сумма заказа 200, но прошло два успешных платежа по 200 — клиенту списали 400. Данные не исправляем, тест не подгоняем: это реальная ошибка платёжной системы, которую нужно передать команде платежей. Выручка в витринах считается по сумме заказа, поэтому двойное списание её не завышает.

## ДЗ 2. Пайплайн на Spark (PostgreSQL → S3/MinIO)

Код в `spark/` (слои `raw → staging → intermediate → marts`, на каждую таблицу пара `<имя>.py` + `<имя>.sh`) и `spark_check/` (автопроверки). Запускается на стенде практики 7, репозиторий клонируется в `study/store_hse`.

| Таблица | Источник | Загрузка | Партиция |
|---|---|---|---|
| `raw/customers`, `raw/products`, `raw/product_categories`, `raw/order_items` | PostgreSQL | полный снимок, `overwrite` | — |
| `raw/orders` | PostgreSQL | окно `[LOAD_DATE-3; LOAD_DATE)` по `order_created_at`, при пустом приёмнике — полная | `order_created_dt` |
| `raw/payments` | PostgreSQL | то же по `paid_at` + всегда `paid_at IS NULL` | `paid_dt` (pending → `__HIVE_DEFAULT_PARTITION__`) |
| `raw/events` | PostgreSQL | окно по `event_time` | `event_dt` |
| `staging/stg_orders`, `staging/stg_payments` | raw | окно по партициям (+ pending для платежей) | `order_date` / `paid_dt` |
| `intermediate/int_orders_with_payments` | staging | окно по партициям | `order_date` |
| `marts/fct_orders` | intermediate | окно по партициям, без тестовых заказов | `order_date` |

Все записи идемпотентны: `mode("overwrite")` + `partitionBy` при `partitionOverwriteMode=dynamic` перезаписывает только партиции окна.

```bash
# одна таблица
docker exec ubuntu-vm bash -c 'cd /home/student/study/store_hse/spark/raw/orders && bash orders.sh --load-date 2026-03-05'
# весь пайплайн + проверки за дату
docker exec ubuntu-vm bash -c 'cd /home/student/study/store_hse/spark_check && bash run_check.sh --load-date 2026-03-05 --log-file checks.log'
# за несколько дат (по умолчанию 2026-03-05 2026-03-06)
docker exec ubuntu-vm bash -c 'bash /home/student/study/store_hse/spark_check/runner.sh'
```
