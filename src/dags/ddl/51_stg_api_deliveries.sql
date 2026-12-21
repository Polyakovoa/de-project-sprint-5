CREATE TABLE IF NOT EXISTS stg.api_deliveries (
    id           serial    NOT NULL,
    object_id    varchar   NOT NULL,
    object_value jsonb     NOT NULL,
    order_ts     timestamp NOT NULL,
    delivery_ts  timestamp NOT NULL,
    load_dttm    timestamp NOT NULL DEFAULT now(),
    CONSTRAINT api_deliveries_pkey PRIMARY KEY (id),
    CONSTRAINT api_deliveries_object_id_uindex UNIQUE (object_id)
);
