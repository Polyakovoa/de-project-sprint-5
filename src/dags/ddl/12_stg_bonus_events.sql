CREATE TABLE IF NOT EXISTS stg.bonussystem_events (
    id          integer                   NOT NULL,
    event_ts    timestamp without time zone NOT NULL,
    event_type  character varying         NOT NULL,
    event_value text                      NOT NULL,
    CONSTRAINT bonussystem_events_pkey PRIMARY KEY (id)
);
CREATE INDEX IF NOT EXISTS idx_bonussystem_events__event_ts
    ON stg.bonussystem_events (event_ts);
