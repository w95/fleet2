-- Schema that Base.metadata.create_all built on Postgres 16 from the models
-- at commit f367f33, the last commit before Alembic migrations. Databases
-- created before migrations (production included) look like this.
--
-- Produced with `pg_dump -s --no-owner --no-privileges` and stripped of
-- session settings and psql meta-commands. Do not regenerate it from the
-- current models: it is the fixture the migration runner's adoption tests
-- compare revision 0001 against.

CREATE TABLE public.boot_time_metrics (
    id integer NOT NULL,
    machine_id character varying(50) NOT NULL,
    region character varying(10) NOT NULL,
    start_requested_at timestamp without time zone NOT NULL,
    started_at timestamp without time zone,
    health_ok_at timestamp without time zone,
    total_ms integer,
    created_at timestamp without time zone NOT NULL
);

CREATE SEQUENCE public.boot_time_metrics_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

ALTER SEQUENCE public.boot_time_metrics_id_seq OWNED BY public.boot_time_metrics.id;

CREATE TABLE public.machine_state_transitions (
    id integer NOT NULL,
    machine_id character varying(50) NOT NULL,
    from_state character varying(20) NOT NULL,
    to_state character varying(20) NOT NULL,
    reason text,
    created_at timestamp without time zone NOT NULL
);

CREATE SEQUENCE public.machine_state_transitions_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

ALTER SEQUENCE public.machine_state_transitions_id_seq OWNED BY public.machine_state_transitions.id;

CREATE TABLE public.machines (
    id character varying(50) NOT NULL,
    pool character varying(20) NOT NULL,
    fly_app character varying(100) NOT NULL,
    region character varying(10) NOT NULL,
    size character varying(50) NOT NULL,
    image text NOT NULL,
    ip character varying(100),
    created_at timestamp without time zone NOT NULL,
    destroyed_at timestamp without time zone,
    session_id character varying(50),
    cost_cents integer,
    hot_since timestamp without time zone,
    total_hot_seconds integer NOT NULL
);

CREATE TABLE public.pool_config (
    id integer NOT NULL,
    desired_pool_size integer NOT NULL,
    warm_pool_min integer NOT NULL,
    max_burst_size integer NOT NULL,
    default_region character varying(10) NOT NULL,
    machine_size character varying(50) NOT NULL,
    machine_memory_mb integer NOT NULL,
    browser_image text NOT NULL,
    paused boolean NOT NULL,
    updated_at timestamp without time zone NOT NULL
);

CREATE TABLE public.pool_events (
    id integer NOT NULL,
    event_type character varying(50) NOT NULL,
    machine_id character varying(50),
    session_id character varying(50),
    details text,
    created_at timestamp without time zone NOT NULL
);

CREATE SEQUENCE public.pool_events_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

ALTER SEQUENCE public.pool_events_id_seq OWNED BY public.pool_events.id;

CREATE TABLE public.session_extensions (
    id integer NOT NULL,
    session_id character varying(50) NOT NULL,
    extended_by integer NOT NULL,
    old_expires_at timestamp without time zone NOT NULL,
    new_expires_at timestamp without time zone NOT NULL,
    created_at timestamp without time zone NOT NULL
);

CREATE SEQUENCE public.session_extensions_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

ALTER SEQUENCE public.session_extensions_id_seq OWNED BY public.session_extensions.id;

CREATE TABLE public.sessions (
    id character varying(50) NOT NULL,
    machine_id character varying(50),
    status character varying(20) NOT NULL,
    api_key character varying(100),
    steel_session_id character varying(100),
    websocket_url text,
    viewer_url text,
    proxy_url text,
    ttl integer NOT NULL,
    created_at timestamp without time zone NOT NULL,
    started_at timestamp without time zone,
    expires_at timestamp without time zone,
    released_at timestamp without time zone,
    release_reason character varying(50)
);

ALTER TABLE ONLY public.boot_time_metrics ALTER COLUMN id SET DEFAULT nextval('public.boot_time_metrics_id_seq'::regclass);

ALTER TABLE ONLY public.machine_state_transitions ALTER COLUMN id SET DEFAULT nextval('public.machine_state_transitions_id_seq'::regclass);

ALTER TABLE ONLY public.pool_events ALTER COLUMN id SET DEFAULT nextval('public.pool_events_id_seq'::regclass);

ALTER TABLE ONLY public.session_extensions ALTER COLUMN id SET DEFAULT nextval('public.session_extensions_id_seq'::regclass);

ALTER TABLE ONLY public.boot_time_metrics
    ADD CONSTRAINT boot_time_metrics_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.machine_state_transitions
    ADD CONSTRAINT machine_state_transitions_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.machines
    ADD CONSTRAINT machines_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.pool_config
    ADD CONSTRAINT pool_config_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.pool_events
    ADD CONSTRAINT pool_events_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.session_extensions
    ADD CONSTRAINT session_extensions_pkey PRIMARY KEY (id);

ALTER TABLE ONLY public.sessions
    ADD CONSTRAINT sessions_pkey PRIMARY KEY (id);

CREATE INDEX ix_machines_pool ON public.machines USING btree (pool);

CREATE INDEX ix_pool_events_event_type ON public.pool_events USING btree (event_type);

CREATE INDEX ix_sessions_status ON public.sessions USING btree (status);

ALTER TABLE ONLY public.machine_state_transitions
    ADD CONSTRAINT machine_state_transitions_machine_id_fkey FOREIGN KEY (machine_id) REFERENCES public.machines(id);

ALTER TABLE ONLY public.session_extensions
    ADD CONSTRAINT session_extensions_session_id_fkey FOREIGN KEY (session_id) REFERENCES public.sessions(id);

