CREATE TABLE IF NOT EXISTS dds.dm_restaurants (
    id              serial    NOT NULL,
    restaurant_id   varchar   NOT NULL,
    restaurant_name varchar   NOT NULL,
    active_from     timestamp NOT NULL,
    active_to       timestamp NOT NULL,
    CONSTRAINT dm_restaurants_pkey PRIMARY KEY (id)
);
