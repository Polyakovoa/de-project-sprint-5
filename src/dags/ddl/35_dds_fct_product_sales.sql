CREATE TABLE IF NOT EXISTS dds.fct_product_sales (
    id            serial         NOT NULL,
    product_id    integer        NOT NULL,
    order_id      integer        NOT NULL,
    count         integer        DEFAULT 0 NOT NULL
        CONSTRAINT fct_product_sales_count_check CHECK (count >= 0),
    price         numeric(19, 5) DEFAULT 0 NOT NULL
        CONSTRAINT fct_product_sales_price_check CHECK (price >= 0),
    total_sum     numeric(19, 5) DEFAULT 0 NOT NULL
        CONSTRAINT fct_product_sales_total_sum_check CHECK (total_sum >= 0),
    bonus_payment numeric(19, 5) DEFAULT 0 NOT NULL
        CONSTRAINT fct_product_sales_bonus_payment_check CHECK (bonus_payment >= 0),
    bonus_grant   numeric(19, 5) DEFAULT 0 NOT NULL
        CONSTRAINT fct_product_sales_bonus_grant_check CHECK (bonus_grant >= 0),
    CONSTRAINT fct_product_sales_pkey PRIMARY KEY (id),
    CONSTRAINT fct_product_sales_product_id_fkey
        FOREIGN KEY (product_id) REFERENCES dds.dm_products (id),
    CONSTRAINT fct_product_sales_order_id_fkey
        FOREIGN KEY (order_id) REFERENCES dds.dm_orders (id)
);
