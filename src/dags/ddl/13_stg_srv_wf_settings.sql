CREATE TABLE IF NOT EXISTS stg.srv_wf_settings (
    id                serial  NOT NULL,
    workflow_key      varchar NOT NULL,
    workflow_settings jsonb   NOT NULL,
    CONSTRAINT srv_wf_settings_pkey PRIMARY KEY (id),
    CONSTRAINT srv_wf_settings_workflow_key_uindex UNIQUE (workflow_key)
);
