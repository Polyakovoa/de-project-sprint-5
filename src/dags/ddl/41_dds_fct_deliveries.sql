CREATE TABLE IF NOT EXISTS dds.fct_deliveries (
    id          serial         NOT NULL,
    order_id    integer        NOT NULL,
    courier_id  integer        NOT NULL,
    delivery_id varchar        NOT NULL,
    delivery_ts timestamp      NOT NULL,
    rate        integer        NOT NULL,
    tip_sum     numeric(14, 2) DEFAULT 0 NOT NULL,
    CONSTRAINT fct_deliveries_pkey PRIMARY KEY (id),
    CONSTRAINT fct_deliveries_delivery_id_uindex UNIQUE (delivery_id),
    CONSTRAINT fct_deliveries_order_id_fkey
        FOREIGN KEY (order_id) REFERENCES dds.dm_orders (id),
    CONSTRAINT fct_deliveries_courier_id_fkey
        FOREIGN KEY (courier_id) REFERENCES dds.dm_couriers (id),
    CONSTRAINT fct_deliveries_rate_check CHECK (rate >= 1 AND rate <= 5),
    CONSTRAINT fct_deliveries_tip_sum_check CHECK (tip_sum >= 0)
);
