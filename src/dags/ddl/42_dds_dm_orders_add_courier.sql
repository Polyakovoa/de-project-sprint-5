ALTER TABLE dds.dm_orders
    ADD COLUMN IF NOT EXISTS courier_id integer;

ALTER TABLE dds.dm_orders
    DROP CONSTRAINT IF EXISTS dm_orders_courier_id_fkey;

ALTER TABLE dds.dm_orders
    ADD CONSTRAINT dm_orders_courier_id_fkey
        FOREIGN KEY (courier_id) REFERENCES dds.dm_couriers (id);
