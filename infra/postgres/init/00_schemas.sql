-- Core banking (the source system) lives in schema core. Everything is synthetic (SPEC C5).
CREATE SCHEMA IF NOT EXISTS core;

CREATE TABLE core.ref_cities (
    city text PRIMARY KEY,
    lat  numeric(8, 4) NOT NULL,
    lon  numeric(8, 4) NOT NULL
);

CREATE TABLE core.customers (
    customer_id text PRIMARY KEY,
    full_name   text NOT NULL,
    phone       text NOT NULL,
    name_token  text,  -- HMAC tokens filled by trigger (02_governance); only tokens leave this DB via CDC
    phone_token text,
    home_city   text NOT NULL REFERENCES core.ref_cities,
    kyc_tier    text NOT NULL CHECK (kyc_tier IN ('MIN', 'FULL', 'ENHANCED')),
    created_at  timestamptz NOT NULL,
    updated_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE core.accounts (
    account_id   text PRIMARY KEY,
    customer_id  text NOT NULL REFERENCES core.customers,
    account_type text NOT NULL CHECK (account_type IN ('SAVINGS', 'CURRENT')),
    status       text NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'FROZEN', 'CLOSED')),
    opened_at    timestamptz NOT NULL,
    updated_at   timestamptz NOT NULL DEFAULT now()
);

-- Append-only KYC tier history kept by the core system; customers.kyc_tier is always its latest row.
CREATE TABLE core.kyc_history (
    kyc_event_id bigserial PRIMARY KEY,
    customer_id  text NOT NULL REFERENCES core.customers,
    kyc_tier     text NOT NULL CHECK (kyc_tier IN ('MIN', 'FULL', 'ENHANCED')),
    valid_from   timestamptz NOT NULL,
    reason       text NOT NULL
);
CREATE INDEX ON core.kyc_history (customer_id, valid_from);

-- Full before-images in the WAL: Flink's debezium-json changelog needs them for UPDATE_BEFORE rows.
ALTER TABLE core.customers REPLICA IDENTITY FULL;
ALTER TABLE core.accounts REPLICA IDENTITY FULL;
ALTER TABLE core.kyc_history REPLICA IDENTITY FULL;
