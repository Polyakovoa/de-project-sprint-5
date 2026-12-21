CREATE TABLE IF NOT EXISTS stg.api_couriers (
    id           serial    NOT NULL,
    object_id    varchar   NOT NULL,
    object_value jsonb     NOT NULL,
    load_dttm    timestamp NOT NULL DEFAULT now(),
    CONSTRAINT api_couriers_pkey PRIMARY KEY (id),
    CONSTRAINT api_couriers_object_id_uindex UNIQUE (object_id)
);
