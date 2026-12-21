CREATE TABLE IF NOT EXISTS stg.bonussystem_ranks (
    id                    integer              NOT NULL,
    name                  character varying(2048) NOT NULL,
    bonus_percent         numeric(19, 5)      NOT NULL,
    min_payment_threshold numeric(19, 5)      NOT NULL,
    CONSTRAINT bonussystem_ranks_pkey PRIMARY KEY (id)
);
