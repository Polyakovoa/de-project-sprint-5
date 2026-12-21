# DWH для фудтех-компании: расчёты с ресторанами и курьерами

## О проекте

Фудтех-компания работает с тремя подсистемами:

- **бонусная система** (PostgreSQL) — ранги пользователей, бонусные балансы и транзакции;
- **система заказов** (MongoDB) — пользователи, рестораны с меню и заказы;
- **курьерская служба** (REST API) — курьеры и факты доставок.

Данные разбросаны по разным системам и хранятся в разных моделях (реляционной, документной, REST), поэтому бизнес не может получить единую картину без ручной склейки. Компания ежемесячно рассчитывается с ресторанами-партнёрами и курьерами, и эти расчёты должны строиться на достоверных, согласованных данных.

**Цель проекта** — построить единое многослойное хранилище данных (DWH), которое объединяет данные трёх источников и формирует готовые витрины для бизнес-пользователей и BI-инструментов (Metabase).

### Задачи

1. **Изучить источники данных** — модели хранения, форматы, технологии доступа (PostgreSQL, MongoDB, REST API с постраничной выдачей).
2. **Спроектировать многослойную модель DWH** — STG (сырые данные as is) → DDS (детальный слой по схеме «снежинка») → CDM (витрины для бизнеса).
3. **Реализовать ETL-процессы на Airflow** — DAG'и с инкрементальной загрузкой, идемпотентные и устойчивые к повторным запускам.
4. **Поддержать историчность изменений** — SCD 2 для измерений `рестораны` и `продукты`, чтобы аналитика за прошлые периоды оставалась корректной при изменении цен или названий.
5. **Объединить данные из разных источников** — связать заказы из MongoDB с курьерами и доставками из API, а также с бонусными транзакциями из PostgreSQL.
6. **Построить витрины**:
   - `cdm.dm_settlement_report` — взаиморасчёты с ресторанами с детализацией по дням;
   - `cdm.dm_courier_ledger` — выплаты курьерам по месяцам с расчётом по рейтинговой модели.
7. **Обеспечить воспроизводимость** — на чистом окружении весь пайплайн должен разворачиваться без ручных шагов (DDL применяется через init-DAG).

### Что получилось в результате

- **9 DAG'ов** в Airflow: один разовый init-DAG и 7 регулярных (каждые 15 минут).
- **3 слоя данных** в PostgreSQL: STG (9 таблиц), DDS (6 измерений + 2 таблицы фактов), CDM (2 витрины).
- **Две витрины**, готовые к подключению из Metabase:
  - `cdm.dm_settlement_report` — суммы выплат ресторанам с учётом комиссии и бонусов;
  - `cdm.dm_courier_ledger` — суммы выплат курьерам с учётом их среднего рейтинга, чаевых и комиссии за обработку платежа.
- **Идемпотентные ETL-процессы** — повторный запуск любого DAG'а не создаёт дублей и не портит данные.
- **Документация** — проектирование (`api_entities.md`), DDL-скрипты (`src/dags/ddl/`), этот README.

---

## Архитектура

```
┌──────────────────┐   ┌──────────────────┐   ┌────────────────────┐
│  PostgreSQL      │   │  MongoDB         │   │  API курьерской    │
│  (бонусная сист.)│   │  (система заказов)│   │  службы            │
└────────┬─────────┘   └────────┬─────────┘   └─────────┬──────────┘
         │                      │                       │
         ▼                      ▼                       ▼
┌─────────────────────────────────────────────────────────────────┐
│  STG (staging)  — сырые данные as is                            │
│  bonussystem_*, ordersystem_*, api_couriers, api_deliveries     │
└──────────────────────────────┬──────────────────────────────────┘
                               ▼
┌─────────────────────────────────────────────────────────────────┐
│  DDS (detail data store) — «снежинка»                           │
│  измерения: dm_users, dm_restaurants, dm_products,              │
│             dm_timestamps, dm_orders, dm_couriers               │
│  факты: fct_product_sales, fct_deliveries                       │
└──────────────────────────────┬──────────────────────────────────┘
                               ▼
┌─────────────────────────────────────────────────────────────────┐
│  CDM (corporate data mart) — витрины                            │
│  dm_settlement_report  — расчёты с ресторанами                  │
│  dm_courier_ledger     — расчёты с курьерами                    │
└─────────────────────────────────────────────────────────────────┘
```

### Особенности реализации

- **Инкрементальная загрузка** через курсоры в `stg.srv_wf_settings` и `dds.srv_wf_settings` (поле `workflow_settings` типа JSON). Для каждого источника и каждой сущности — свой ключ (`workflow_key`).
- **SCD 2** для `dds.dm_restaurants` и `dds.dm_products`: при изменении названия или цены создаётся новая версия записи, а старая закрывается (`active_to` = момент изменения). Актуальные версии определяются по `active_to = '2099-12-31 00:00:00'`.
- **Обработка outbox** (паттерн Transactional Outbox) — изменения из бонусной системы читаются из `stg.bonussystem_events` с сортировкой по `id` и сохранением курсора.
- **Постраничная загрузка из API** — `limit=50` и `offset` с сортировкой по `sort_field`, чтобы не пропустить данные.
- **Идемпотентность** — везде `ON CONFLICT ... DO UPDATE` (или `DO NOTHING`) по бизнес-ключам; повторный запуск DAG'а не создаёт дублей.
- **Дата отчёта в витрине курьеров** — дата **заказа** (а не доставки), чтобы ночные заказы, доставленные на следующий день, попадали в правильный месяц.

---

## Структура репозитория

```
.
├── README.md                    # этот файл
├── api_entities.md              # проектирование витрины и сущностей API
├── docker-compose.yml           # инфраструктура (Airflow + Postgres + Metabase)
├── .gitignore
└── src/
    └── dags/
        ├── init_ddl_dag.py                       # применяет DDL-скрипты
        ├── load_ranks_dag.py                     # STG: бонусная система (PostgreSQL)
        ├── load_ordersystem_orders_dag.py        # STG: заказы (MongoDB)
        ├── load_ordersystem_users_dag.py         # STG: пользователи (MongoDB)
        ├── load_ordersystem_restaurants_dag.py   # STG: рестораны (MongoDB)		
        ├── load_api_stg_dag.py                   # STG: курьеры и доставки (API)
        ├── load_dds_dm_couriers_dag.py           # DDS: курьеры
        ├── load_dds_dm_users_dag.py              # DDS: пользователи, рестораны,
        │                                         #      продукты, заказы, факты
        ├── load_cdm_dm_settlement_report_dag.py  # CDM: обе витрины
        ├── certificates/
        │   └── PracticumSp5MongoDb.crt           # CA-сертификат для MongoDB
        ├── ddl/                                  # DDL-скрипты (22 файла)
        │   ├── 00_schemas.sql
        │   ├── 10_stg_bonus_users.sql
        │   ├── ...
        │   └── 61_cdm_dm_courier_ledger.sql
        └── lib/
            ├── __init__.py
            ├── dict_util.py
            ├── mongo_connect.py
            └── pg_connect.py
```

---

## Быстрый старт

### Требования

- Docker Desktop (Windows/macOS) или Docker Engine + Docker Compose (Linux)
- Git

### 1. Клонировать репозиторий

```bash
git clone https://github.com/<ваш_username>/de-project-sprint-5.git
cd de-project-sprint-5
```

### 2. Создать `.env`

В корне проекта (рядом с `docker-compose.yml`):

```dotenv
AIRFLOW_DAGS_DIR=<полный путь до src/dags>
```

Пример для Windows:

```dotenv
AIRFLOW_DAGS_DIR=C:/Users/Oleg/Desktop/de-project-sprint-5/src/dags
```

### 3. Запустить контейнеры

```bash
docker compose up -d
```

После запуска доступны:
- **Airflow**: http://localhost:3000/airflow (логин `AirflowAdmin` / пароль `airflow_pass`)
- **PostgreSQL (хранилище)**: `localhost:15432`, БД `de`, пользователь `jovyan` / пароль `jovyan`
- **Metabase**: http://localhost:3333

### 4. Настроить Airflow

#### Connections (Admin → Connections)

| Conn Id | Type | Host | Port | Schema | Login | Password | Extra |
|---|---|---|---|---|---|---|---|
| `PG_WAREHOUSE_CONNECTION` | Postgres | `localhost` | `5432` | `de` | `jovyan` | `jovyan` | `{"sslmode": "disable"}` |
| `PG_ORIGIN_BONUS_SYSTEM_CONNECTION` | Postgres | `rc1d-0qsk0su5rj901h9m.mdb.yandexcloud.net` | `6432` | `de-public` | `student` | `student1` | `{"sslmode": "require"}` |

#### Variables (Admin → Variables)

| Key | Value |
|---|---|
| `MONGO_DB_CERTIFICATE_PATH` | `/lessons/dags/certificates/PracticumSp5MongoDb.crt` |
| `MONGO_DB_USER` | `student` |
| `MONGO_DB_PASSWORD` | `student1` |
| `MONGO_DB_HOST` | `rc1a-ba83ae33hvt4pokq.mdb.yandexcloud.net:27018` |
| `MONGO_DB_REPLICA_SET` | `rs01` |
| `MONGO_DB_DATABASE_NAME` | `db-mongo` |
| `API_BASE_URL` | `https://d5d04q7d963eapoepsqr.apigw.yandexcloud.net` |
| `API_NICKNAME` | `<ваш никнейм>` |
| `API_COHORT` | `<номер вашей когорты>` |
| `API_KEY` | `25c27781-8fde-4b30-a22e-524044a7580f` |
| `EXAMPLE_STG_DDL_FILES_PATH` | `/lessons/dags/examples/stg/init_schema_dag/ddl` |

### 5. Инициализировать структуру БД

В UI Airflow найдите DAG **`sprint5_init_ddl_dag`** и нажмите **Trigger DAG** (один раз). Он применит все 22 DDL-скрипта из `src/dags/ddl/` в правильном порядке. Все скрипты идемпотентны (`CREATE TABLE IF NOT EXISTS`, `ADD COLUMN IF NOT EXISTS`) — повторный запуск безопасен.

### 6. Запустить DAG'и

В порядке зависимостей (или просто дождаться расписания — каждый DAG работает раз в 15 минут):

1. `load_bonus_system_dag` — загрузка `ranks`, `users`, `outbox` из PostgreSQL бонусной системы в STG.
2. `sprint5_stg_order_system_users`, `sprint5_stg_order_system_orders`, `sprint5_stg_order_system_restaurants` — пользователи, заказы и рестораны из MongoDB в STG.
3. `sprint5_api_stg_dag` — курьеры и доставки за последние 7 дней из API в STG.
4. `sprint5_dds_dm_couriers` — измерение курьеров в DDS.
5. `sprint5_dds_dm_users` — измерения пользователей/ресторанов/продуктов/времени, заказы, факты продаж, факты доставок, связь заказов с курьерами.
6. `sprint5_cdm_dm_settlement_report` — витрины `dm_settlement_report` и `dm_courier_ledger`.

---

## DAG'и

| DAG | Файл | Назначение | Расписание |
|---|---|---|---|
| `sprint5_init_ddl_dag` | `init_ddl_dag.py` | Применение DDL-скриптов (один раз при развёртывании) | вручную |
| `load_bonus_system_dag` | `load_ranks_dag.py` | STG ← PostgreSQL бонусной системы (`ranks`, `users`, `outbox`) | `0/15 * * * *` |
| `sprint5_stg_order_system_users` | `load_ordersystem_users_dag.py` | STG ← MongoDB коллекция `users` | `0/15 * * * *` |
| `sprint5_stg_order_system_orders` | `load_ordersystem_orders_dag.py` | STG ← MongoDB коллекция `orders` | `0/15 * * * *` |
| `sprint5_api_stg_dag` | `load_api_stg_dag.py` | STG ← REST API (`/couriers`, `/deliveries`) | `0/15 * * * *` |
| `sprint5_dds_dm_couriers` | `load_dds_dm_couriers_dag.py` | DDS: `dm_couriers` ← `stg.api_couriers` | `0/15 * * * *` |
| `sprint5_dds_dm_users` | `load_dds_dm_users_dag.py` | DDS: все измерения и факты из STG | `0/15 * * * *` |
| `sprint5_cdm_dm_settlement_report` | `load_cdm_dm_settlement_report_dag.py` | CDM: витрины `dm_settlement_report`, `dm_courier_ledger` | `0/15 * * * *` |
| `sprint5_stg_order_system_restaurants` | `load_ordersystem_restaurants_dag.py` | STG ← MongoDB коллекция `restaurants` | `0/15 * * * *` |

---

## Модель данных

### STG (staging)

| Таблица | Источник | Описание |
|---|---|---|
| `stg.bonussystem_users` | PostgreSQL: `users` | Пользователи бонусной системы |
| `stg.bonussystem_ranks` | PostgreSQL: `ranks` | Ранги (уровни) пользователей |
| `stg.bonussystem_events` | PostgreSQL: `outbox` | События бонусной системы (JSON) |
| `stg.ordersystem_users` | MongoDB: `users` | Пользователи (JSON as is) |
| `stg.ordersystem_restaurants` | MongoDB: `restaurants` | Рестораны с меню (JSON as is) |
| `stg.ordersystem_orders` | MongoDB: `orders` | Заказы (JSON as is) |
| `stg.api_couriers` | API `/couriers` | Курьеры (JSON as is) |
| `stg.api_deliveries` | API `/deliveries` | Доставки за 7 дней (JSON as is) |
| `stg.srv_wf_settings` | — | Курсоры инкрементальной загрузки |

### DDS (detail data store) — «снежинка»

**Измерения:**

| Таблица | SCD | Поля |
|---|---|---|
| `dds.dm_users` | SCD 1 | `id`, `user_id`, `user_name`, `user_login` |
| `dds.dm_restaurants` | SCD 2 | `id`, `restaurant_id`, `restaurant_name`, `active_from`, `active_to` |
| `dds.dm_products` | SCD 2 | `id`, `restaurant_id`, `product_id`, `product_name`, `product_price`, `active_from`, `active_to` |
| `dds.dm_timestamps` | — | `id`, `ts`, `year`, `month`, `day`, `time`, `date` |
| `dds.dm_couriers` | SCD 1 | `id`, `courier_id`, `courier_name` |
| `dds.dm_orders` | — | `id`, `order_key`, `order_status`, `restaurant_id`, `timestamp_id`, `user_id`, `courier_id` |

**Факты:**

| Таблица | Описание |
|---|---|
| `dds.fct_product_sales` | Продажи по позициям заказов (`product_id`, `order_id`, `count`, `price`, `total_sum`, `bonus_payment`, `bonus_grant`) |
| `dds.fct_deliveries` | Доставки (`order_id`, `courier_id`, `delivery_id`, `delivery_ts`, `rate`, `tip_sum`) |
| `dds.srv_wf_settings` | Курсоры инкрементальной загрузки |

### CDM (corporate data mart) — витрины

#### `cdm.dm_settlement_report` — расчёты с ресторанами (детализация по дням)

| Поле | Формула / источник |
|---|---|
| `restaurant_id`, `restaurant_name` | из `dds.dm_restaurants` |
| `settlement_date` | дата заказа (`dds.dm_timestamps.date`) |
| `orders_count` | `COUNT(DISTINCT order_id)` |
| `orders_total_sum` | `SUM(fct_product_sales.total_sum)` |
| `orders_bonus_payment_sum` | `SUM(fct_product_sales.bonus_payment)` |
| `orders_bonus_granted_sum` | `SUM(fct_product_sales.bonus_grant)` |
| `order_processing_fee` | `orders_total_sum * 0.25` |
| `restaurant_reward_sum` | `orders_total_sum - orders_bonus_payment_sum - order_processing_fee` |

Учитываются только заказы в статусе `CLOSED`. Ключ уникальности: `(restaurant_id, settlement_date)`.

#### `cdm.dm_courier_ledger` — расчёты с курьерами (по месяцам)

| Поле | Формула / источник |
|---|---|
| `courier_id`, `courier_name` | из `dds.dm_couriers` |
| `settlement_year`, `settlement_month` | год и месяц даты заказа (`dds.dm_timestamps`) |
| `orders_count` | `COUNT(DISTINCT order_id)` |
| `orders_total_sum` | `SUM(fct_product_sales.total_sum)` |
| `rate_avg` | `ROUND(AVG(fct_deliveries.rate), 2)` за месяц |
| `order_processing_fee` | `orders_total_sum * 0.25` |
| `courier_order_sum` | сумма выплат за каждый заказ по правилу от `rate_avg` (см. ниже) |
| `courier_tips_sum` | `SUM(fct_deliveries.tip_sum)` |
| `courier_reward_sum` | `courier_order_sum + courier_tips_sum * 0.95` |

Правило расчёта выплаты за заказ в зависимости от среднего рейтинга курьера `r` за месяц:

| Условие | Процент от заказа | Минимум |
|---|---|---|
| `r < 4` | 5% | 100 ₽ |
| `4 ≤ r < 4.5` | 7% | 150 ₽ |
| `4.5 ≤ r < 4.9` | 8% | 175 ₽ |
| `r ≥ 4.9` | 10% | 200 ₽ |

Дата отчёта — дата заказа (а не доставки). Учитываются только заказы в статусе `CLOSED`. Ключ уникальности: `(courier_id, settlement_year, settlement_month)`.

---

## Проверка

После запуска всех DAG'ов можно проверить результат:

```sql
-- Количество строк в слоях
SELECT 'stg.api_couriers' AS t, COUNT(*) FROM stg.api_couriers
UNION ALL SELECT 'stg.api_deliveries', COUNT(*) FROM stg.api_deliveries
UNION ALL SELECT 'dds.dm_couriers', COUNT(*) FROM dds.dm_couriers
UNION ALL SELECT 'dds.fct_deliveries', COUNT(*) FROM dds.fct_deliveries
UNION ALL SELECT 'cdm.dm_courier_ledger', COUNT(*) FROM cdm.dm_courier_ledger
UNION ALL SELECT 'cdm.dm_settlement_report', COUNT(*) FROM cdm.dm_settlement_report;
UNION ALL SELECT 'stg.ordersystem_restaurants', COUNT(*) FROM stg.ordersystem_restaurants
UNION ALL SELECT 'dds.dm_restaurants', COUNT(*) FROM dds.dm_restaurants
UNION ALL SELECT 'dds.dm_products', COUNT(*) FROM dds.dm_products
UNION ALL SELECT 'dds.dm_orders', COUNT(*) FROM dds.dm_orders
UNION ALL SELECT 'dds.fct_product_sales', COUNT(*) FROM dds.fct_product_sales

-- Сводка по витрине курьеров
SELECT settlement_year, settlement_month,
       COUNT(*) AS couriers,
       SUM(orders_count) AS orders,
       ROUND(SUM(courier_reward_sum), 2) AS total_reward
FROM cdm.dm_courier_ledger
GROUP BY settlement_year, settlement_month;
```

---

## Примечания

- **Идемпотентность.** Все DAG'и можно запускать повторно: для STG и DDS используются `ON CONFLICT ... DO UPDATE` (или `DO NOTHING`), для CDM — `ON CONFLICT ... DO UPDATE` по бизнес-ключам.
- **Курсоры инкрементальной загрузки** хранятся в `stg.srv_wf_settings` и `dds.srv_wf_settings` в поле `workflow_settings` (JSON).
- **Сертификат MongoDB** лежит в `src/dags/certificates/PracticumSp5MongoDb.crt`, при запуске контейнера доступен как `/lessons/dags/certificates/PracticumSp5MongoDb.crt`.
- **Секреты.** В репозитории нет `.env` и паролей — они задаются в Airflow UI (Variables / Connections). В README приведены учебные значения для воспроизводимости.
- **Volume.** В `docker-compose.yml` используется именованный volume `s5t4postgresql` без `external: true` — Docker создаст его автоматически при первом запуске. Если нужно переиспользовать volume из другого проекта, добавьте `external: true` и `name: <существующее_имя>`.
