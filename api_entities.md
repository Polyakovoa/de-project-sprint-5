# Проектирование витрины расчётов с курьерами

## 1. Поля витрины `cdm.dm_courier_ledger`

| Поле | Источник / расчёт |
|---|---|
| `id` | автоинкремент |
| `courier_id` | API `/couriers` `_id` (или `/deliveries` `courier_id`) |
| `courier_name` | API `/couriers` `name` |
| `settlement_year` | год даты заказа (`dds.dm_timestamps.year` по `order_ts`) |
| `settlement_month` | месяц даты заказа (`dds.dm_timestamps.month`) |
| `orders_count` | кол-во заказов (из `dds.fct_product_sales` / `dds.dm_orders`) |
| `orders_total_sum` | сумма заказов (из `dds.fct_product_sales`) |
| `rate_avg` | средний рейтинг из доставок (`dds.fct_deliveries.rate`) |
| `order_processing_fee` | `orders_total_sum * 0.25` |
| `courier_order_sum` | расчёт по правилам рейтинга от суммы каждого заказа |
| `courier_tips_sum` | сумма чаевых (`dds.fct_deliveries.tip_sum`) |
| `courier_reward_sum` | `courier_order_sum + courier_tips_sum * 0.95` |

## 2. Таблицы DDS

### Уже есть в хранилище
- `dds.dm_orders` — заказы (`order_key`, `restaurant_id`, `timestamp_id`, `user_id` и др.)
- `dds.dm_timestamps` — даты/время (`ts`, `year`, `month`, `day`, `date`, `time`)
- `dds.fct_product_sales` — факты продаж (`order_id`, `total_sum`, `bonus_payment`, `bonus_grant` и др.)
- `dds.dm_users`, `dds.dm_restaurants`, `dds.dm_products` — справочники

### Новые таблицы
- `dds.dm_couriers` — измерение курьеров:
  - `id` (PK, serial)
  - `courier_id` (varchar, уникальный)
  - `courier_name` (varchar)
- `dds.fct_deliveries` — факты доставок:
  - `id` (PK, serial)
  - `order_id` (FK → `dds.dm_orders.id`)
  - `courier_id` (FK → `dds.dm_couriers.id`)
  - `delivery_id` (varchar)
  - `delivery_ts` (timestamp)
  - `rate` (int)
  - `tip_sum` (numeric)

### Изменения существующих таблиц
- `dds.dm_orders`: добавить поле `courier_id` (int, FK → `dds.dm_couriers.id`).

## 3. Сущности и поля из API

### `GET /couriers`
- `_id` → `courier_id`
- `name` → `courier_name`

### `GET /deliveries`
- `order_id` → связь с `dds.dm_orders.order_key`
- `courier_id` → связь с `dds.dm_couriers.courier_id`
- `delivery_id` → `fct_deliveries.delivery_id`
- `order_ts` → дата заказа (для привязки к `dm_timestamps`)
- `delivery_ts` → `fct_deliveries.delivery_ts`
- `rate` → `fct_deliveries.rate`
- `tip_sum` → `fct_deliveries.tip_sum`
- `address` — не используется в витрине (можно сохранить в STG)
- `sum` — не используется (сумма берётся из `fct_product_sales`)

### `GET /restaurants`
- Не используется в проекте, так как рестораны уже загружены из MongoDB.