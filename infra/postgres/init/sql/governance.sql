-- Case management + governance: roles, PII tokenisation, maker-checker workflow, hash-chained audit log.
-- Run by 02_governance.sh with psql variables :app_pw and :hmac_key (dev-only values from .env).
CREATE EXTENSION IF NOT EXISTS pgcrypto;
CREATE SCHEMA governance;
CREATE SCHEMA case_mgmt;

-- ---------------------------------------------------------------- roles
CREATE ROLE analyst NOLOGIN;
CREATE ROLE investigator NOLOGIN;
CREATE ROLE approver NOLOGIN;
-- The API holds no privileges of its own (NOINHERIT): every request runs under SET ROLE <user's role>.
CREATE ROLE case_api LOGIN NOINHERIT PASSWORD :'app_pw';
GRANT analyst, investigator, approver TO case_api;
CREATE ROLE alert_sink LOGIN PASSWORD :'app_pw';
CREATE ROLE analyst_login LOGIN PASSWORD :'app_pw' IN ROLE analyst;
CREATE ROLE investigator_login LOGIN PASSWORD :'app_pw' IN ROLE investigator;
GRANT USAGE ON SCHEMA governance, case_mgmt TO analyst, investigator, approver, alert_sink, case_api;

-- ---------------------------------------------------------------- hash-chained, append-only audit log
CREATE SEQUENCE case_mgmt.audit_seq;
CREATE TABLE case_mgmt.audit_log (
    seq       bigint PRIMARY KEY,
    at        timestamptz NOT NULL,
    actor     text NOT NULL,
    action    text NOT NULL,
    entity    text NOT NULL,
    payload   jsonb NOT NULL,
    prev_hash text NOT NULL,
    row_hash  text NOT NULL
);

-- Canonical row hash. Timestamp as epoch microseconds so the hash never depends on session TimeZone.
CREATE FUNCTION case_mgmt.audit_hash(prev text, seq bigint, at timestamptz, actor text, action text,
                                     entity text, payload jsonb) RETURNS text
LANGUAGE sql IMMUTABLE AS $$
    SELECT encode(digest(concat_ws('|', prev, seq, (extract(epoch FROM at) * 1000000)::bigint,
                                   actor, action, entity, payload::text), 'sha256'), 'hex')
$$;

-- seq and the link to the previous row are assigned under a lock, so chain order == seq order even
-- with concurrent writers.
CREATE FUNCTION case_mgmt.audit_chain() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE prev text;
BEGIN
    PERFORM pg_advisory_xact_lock(hashtext('case_mgmt.audit_log'));
    SELECT row_hash INTO prev FROM case_mgmt.audit_log ORDER BY seq DESC LIMIT 1;
    NEW.seq := nextval('case_mgmt.audit_seq');
    NEW.at := clock_timestamp();
    NEW.prev_hash := COALESCE(prev, 'GENESIS');
    NEW.row_hash := case_mgmt.audit_hash(NEW.prev_hash, NEW.seq, NEW.at, NEW.actor, NEW.action, NEW.entity,
                                         NEW.payload);
    RETURN NEW;
END $$;
CREATE TRIGGER audit_chain BEFORE INSERT ON case_mgmt.audit_log
    FOR EACH ROW EXECUTE FUNCTION case_mgmt.audit_chain();

CREATE FUNCTION case_mgmt.audit_immutable() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'audit_log is append-only (% rejected)', TG_OP USING ERRCODE = 'insufficient_privilege';
END $$;
CREATE TRIGGER audit_immutable BEFORE UPDATE OR DELETE ON case_mgmt.audit_log
    FOR EACH ROW EXECUTE FUNCTION case_mgmt.audit_immutable();
CREATE TRIGGER audit_no_truncate BEFORE TRUNCATE ON case_mgmt.audit_log
    FOR EACH STATEMENT EXECUTE FUNCTION case_mgmt.audit_immutable();

CREATE FUNCTION case_mgmt.verify_audit_chain()
RETURNS TABLE (ok boolean, rows_checked bigint, first_bad_seq bigint)
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = case_mgmt, public AS $$
DECLARE r record; prev text := 'GENESIS'; n bigint := 0;
BEGIN
    FOR r IN SELECT * FROM case_mgmt.audit_log ORDER BY seq LOOP
        n := n + 1;
        IF r.prev_hash <> prev
           OR r.row_hash <> case_mgmt.audit_hash(prev, r.seq, r.at, r.actor, r.action, r.entity, r.payload) THEN
            RETURN QUERY SELECT false, n, r.seq;
            RETURN;
        END IF;
        prev := r.row_hash;
    END LOOP;
    RETURN QUERY SELECT true, n, NULL::bigint;
END $$;
GRANT EXECUTE ON FUNCTION case_mgmt.verify_audit_chain() TO analyst, investigator, approver;

CREATE FUNCTION case_mgmt.audit(p_actor text, p_action text, p_entity text, p_payload jsonb) RETURNS void
LANGUAGE sql SECURITY DEFINER SET search_path = case_mgmt, public AS $$
    INSERT INTO case_mgmt.audit_log (actor, action, entity, payload) VALUES (p_actor, p_action, p_entity, p_payload)
$$;
REVOKE ALL ON FUNCTION case_mgmt.audit(text, text, text, jsonb) FROM PUBLIC;

-- ---------------------------------------------------------------- PII tokenisation (at the CDC boundary)
-- Deterministic HMAC-SHA256 tokens (joinable, not reversible without the vault). The key would live in a
-- KMS/HSM in production; here it is a dev-only value from .env, readable only by the table owner.
CREATE TABLE governance.tokenisation_key (
    id  boolean PRIMARY KEY DEFAULT true CHECK (id),
    key bytea NOT NULL
);
INSERT INTO governance.tokenisation_key (key) VALUES (convert_to(:'hmac_key', 'UTF8'));

CREATE TABLE governance.pii_vault (
    token     text PRIMARY KEY,
    kind      text NOT NULL,
    plaintext text NOT NULL
);

CREATE FUNCTION governance.tokenise(p_kind text, p_value text) RETURNS text
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = governance, public AS $$
    SELECT 'tok_' || left(encode(hmac(convert_to(p_kind || ':' || p_value, 'UTF8'),
                                      (SELECT key FROM governance.tokenisation_key), 'sha256'), 'hex'), 32)
$$;
REVOKE ALL ON FUNCTION governance.tokenise(text, text) FROM PUBLIC;  -- no dictionary attacks on tokens

CREATE FUNCTION governance.tokenise_customer() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = governance, public AS $$
BEGIN
    NEW.name_token := governance.tokenise('name', NEW.full_name);
    NEW.phone_token := governance.tokenise('phone', NEW.phone);
    INSERT INTO governance.pii_vault VALUES (NEW.name_token, 'name', NEW.full_name),
                                            (NEW.phone_token, 'phone', NEW.phone)
    ON CONFLICT (token) DO NOTHING;
    RETURN NEW;
END $$;
CREATE TRIGGER customers_tokenise BEFORE INSERT OR UPDATE OF full_name, phone ON core.customers
    FOR EACH ROW EXECUTE FUNCTION governance.tokenise_customer();
UPDATE core.customers SET full_name = full_name;  -- backfill tokens for the seed

-- Only investigators may detokenise, and every call is written to the audit chain.
CREATE FUNCTION governance.detokenise(p_token text) RETURNS text
LANGUAGE plpgsql SECURITY DEFINER SET search_path = governance, public AS $$
DECLARE v text;
BEGIN
    SELECT plaintext INTO v FROM governance.pii_vault WHERE token = p_token;
    PERFORM case_mgmt.audit(COALESCE(NULLIF(current_setting('app.user_id', true), ''), session_user),
                            'detokenise', 'token:' || p_token, jsonb_build_object('found', v IS NOT NULL));
    RETURN v;
END $$;
REVOKE ALL ON FUNCTION governance.detokenise(text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION governance.detokenise(text) TO investigator;

-- ---------------------------------------------------------------- alerts -> cases, maker-checker
CREATE TABLE case_mgmt.app_users (
    user_id text PRIMARY KEY,
    roles   text[] NOT NULL CHECK (roles <@ ARRAY['analyst', 'investigator', 'approver'])
);
INSERT INTO case_mgmt.app_users VALUES
    ('analyst1', '{analyst}'), ('investigator1', '{investigator}'), ('investigator2', '{investigator}'),
    ('approver1', '{approver}'), ('lead1', '{investigator,approver}');  -- lead1 can do both, never on one case
GRANT SELECT ON case_mgmt.app_users TO case_api;

CREATE TABLE case_mgmt.alerts (
    alert_id         text PRIMARY KEY,  -- content hash from the stream job => replays are no-ops
    rule_id          text NOT NULL,
    rule_version     text NOT NULL,
    severity         text NOT NULL CHECK (severity IN ('MEDIUM', 'HIGH', 'CRITICAL')),
    account_id       text NOT NULL,
    customer_id      text,
    kyc_tier         text,
    evidence_txn_ids text[] NOT NULL CHECK (cardinality(evidence_txn_ids) > 0),
    first_event_time timestamptz NOT NULL,
    last_event_time  timestamptz NOT NULL,
    detected_at      timestamptz NOT NULL,
    details          text,
    ingested_at      timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE case_mgmt.cases (
    case_id              bigserial PRIMARY KEY,
    alert_id             text NOT NULL UNIQUE REFERENCES case_mgmt.alerts,
    status               text NOT NULL DEFAULT 'OPEN' CHECK (status IN ('OPEN', 'PROPOSED', 'CLOSED')),
    proposed_disposition text CHECK (proposed_disposition IN ('CONFIRMED_FRAUD', 'FALSE_POSITIVE', 'STR_FILED')),
    proposal_note        text,
    proposed_by          text REFERENCES case_mgmt.app_users,
    proposed_at          timestamptz,
    approved_by          text REFERENCES case_mgmt.app_users,
    closed_at            timestamptz,
    final_disposition    text,
    opened_at            timestamptz NOT NULL DEFAULT now(),
    updated_at           timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT maker_checker CHECK (approved_by IS NULL OR approved_by <> proposed_by),
    CONSTRAINT closed_is_approved CHECK (status <> 'CLOSED' OR (approved_by IS NOT NULL AND final_disposition IS NOT NULL))
);
ALTER TABLE case_mgmt.cases REPLICA IDENTITY FULL;  -- captured by CDC for the batch SLA marts
CREATE INDEX ON case_mgmt.cases (status);

CREATE FUNCTION case_mgmt.has_role(p_user text, p_role text) RETURNS boolean
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = case_mgmt, public AS $$ SELECT EXISTS (SELECT 1 FROM case_mgmt.app_users WHERE user_id = p_user AND p_role = ANY (roles)) $$;

CREATE FUNCTION case_mgmt.enforce_workflow() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.status = 'OPEN' AND NEW.status = 'PROPOSED' THEN
        IF NEW.proposed_disposition IS NULL OR NOT case_mgmt.has_role(NEW.proposed_by, 'investigator') THEN
            RAISE EXCEPTION 'only an investigator can propose a disposition' USING ERRCODE = 'insufficient_privilege';
        END IF;
        NEW.proposed_at := now();
    ELSIF OLD.status = 'PROPOSED' AND NEW.status = 'CLOSED' THEN
        IF NOT case_mgmt.has_role(NEW.approved_by, 'approver') THEN
            RAISE EXCEPTION 'only an approver can close a case' USING ERRCODE = 'insufficient_privilege';
        END IF;
        IF NEW.approved_by = OLD.proposed_by THEN
            RAISE EXCEPTION 'maker-checker violation: % proposed this disposition and cannot approve it',
                OLD.proposed_by USING ERRCODE = 'check_violation';
        END IF;
        NEW.proposed_by := OLD.proposed_by;  -- the proposal is frozen once made
        NEW.proposed_disposition := OLD.proposed_disposition;
        NEW.final_disposition := OLD.proposed_disposition;
        NEW.closed_at := now();
    ELSE
        RAISE EXCEPTION 'invalid case transition % -> %', OLD.status, NEW.status USING ERRCODE = 'check_violation';
    END IF;
    NEW.updated_at := now();
    RETURN NEW;
END $$;
CREATE TRIGGER cases_workflow BEFORE UPDATE ON case_mgmt.cases
    FOR EACH ROW EXECUTE FUNCTION case_mgmt.enforce_workflow();

CREATE FUNCTION case_mgmt.audit_case() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = case_mgmt, public AS $$
BEGIN
    PERFORM case_mgmt.audit(
        CASE NEW.status WHEN 'OPEN' THEN 'system:alert-sink' WHEN 'PROPOSED' THEN NEW.proposed_by
                        ELSE NEW.approved_by END,
        'case_' || lower(NEW.status), 'case:' || NEW.case_id,
        jsonb_build_object('alert_id', NEW.alert_id, 'disposition', NEW.proposed_disposition,
                           'note', NEW.proposal_note));
    RETURN NULL;
END $$;
CREATE TRIGGER cases_audit AFTER INSERT OR UPDATE ON case_mgmt.cases
    FOR EACH ROW EXECUTE FUNCTION case_mgmt.audit_case();

CREATE FUNCTION case_mgmt.open_case() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = case_mgmt, public AS $$
BEGIN
    INSERT INTO case_mgmt.cases (alert_id) VALUES (NEW.alert_id);
    RETURN NULL;
END $$;
CREATE TRIGGER alerts_open_case AFTER INSERT ON case_mgmt.alerts
    FOR EACH ROW EXECUTE FUNCTION case_mgmt.open_case();

-- Role-scoped access: everyone sees tokens via this view (owner rights); nobody gets the core schema.
CREATE VIEW case_mgmt.v_cases AS
SELECT c.case_id, c.status, c.proposed_disposition, c.proposed_by, c.approved_by, c.final_disposition,
       c.opened_at, c.closed_at, a.alert_id, a.rule_id, a.rule_version, a.severity, a.account_id,
       a.customer_id, a.kyc_tier, a.evidence_txn_ids, a.detected_at, a.details, cu.name_token, cu.phone_token
FROM case_mgmt.cases c
JOIN case_mgmt.alerts a USING (alert_id)
LEFT JOIN core.customers cu ON cu.customer_id = a.customer_id;

GRANT SELECT ON case_mgmt.v_cases, case_mgmt.cases, case_mgmt.alerts, case_mgmt.audit_log
    TO analyst, investigator, approver;  -- the audit log holds tokens only, never PII
GRANT UPDATE (status, proposed_disposition, proposal_note, proposed_by) ON case_mgmt.cases TO investigator;
GRANT UPDATE (status, approved_by) ON case_mgmt.cases TO approver;
GRANT SELECT, INSERT ON case_mgmt.alerts TO alert_sink;

-- ---------------------------------------------------------------- data-quality gate results (batch layer)
CREATE ROLE batch_writer LOGIN PASSWORD :'app_pw';
CREATE TABLE governance.dq_runs (
    run_id        text PRIMARY KEY,
    checked_at    timestamptz NOT NULL DEFAULT now(),
    tests_total   int NOT NULL,
    tests_failed  int NOT NULL,
    models_failed int NOT NULL,
    blocked       boolean NOT NULL,
    published_at  timestamptz
);
CREATE TABLE governance.dq_incidents (
    incident_id bigserial PRIMARY KEY,
    run_id      text NOT NULL REFERENCES governance.dq_runs,
    node        text NOT NULL,
    status      text NOT NULL,
    failures    bigint,
    message     text,
    created_at  timestamptz NOT NULL DEFAULT now()
);
GRANT USAGE ON SCHEMA governance TO batch_writer;
GRANT SELECT, INSERT, UPDATE ON governance.dq_runs, governance.dq_incidents TO batch_writer;
GRANT USAGE ON SEQUENCE governance.dq_incidents_incident_id_seq TO batch_writer;

-- Read-only login for Grafana panels (DQ pass rate, case ageing). Tokens only; no PII reachable.
CREATE ROLE grafana_ro LOGIN PASSWORD :'app_pw';
GRANT USAGE ON SCHEMA governance, case_mgmt TO grafana_ro;
GRANT SELECT ON governance.dq_runs, case_mgmt.cases, case_mgmt.alerts TO grafana_ro;

-- ---------------------------------------------------------------- rule registry (rules as data, versioned)
-- Parameters of a version are immutable once written; only its status moves (candidate -> active -> retired), at most
-- one version per rule is active, and every change is audited. The active versions are what detection.sql deploys;
-- the backtest replays bronze Parquet through any set of versions to compare them before promotion.
CREATE TABLE governance.rule_versions (
    rule_id      text NOT NULL,
    rule_version text NOT NULL,
    status       text NOT NULL CHECK (status IN ('candidate', 'active', 'retired')),
    params       jsonb NOT NULL,
    description  text NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (rule_id, rule_version)
);
CREATE UNIQUE INDEX one_active_version ON governance.rule_versions (rule_id) WHERE status = 'active';

CREATE FUNCTION governance.rule_versions_guard() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = governance, public AS $$
BEGIN
    IF TG_OP = 'UPDATE' AND (NEW.params IS DISTINCT FROM OLD.params OR NEW.rule_id <> OLD.rule_id
                             OR NEW.rule_version <> OLD.rule_version) THEN
        RAISE EXCEPTION 'rule versions are immutable; create a new version' USING ERRCODE = 'check_violation';
    END IF;
    PERFORM case_mgmt.audit(session_user, 'rule_version_' || lower(TG_OP), 'rule:' || NEW.rule_id || ':' || NEW.rule_version,
                            jsonb_build_object('status', NEW.status, 'params', NEW.params));
    RETURN NEW;
END $$;
CREATE TRIGGER rule_versions_guard BEFORE INSERT OR UPDATE ON governance.rule_versions
    FOR EACH ROW EXECUTE FUNCTION governance.rule_versions_guard();

INSERT INTO governance.rule_versions (rule_id, rule_version, status, params, description) VALUES
    ('R1', 'v1', 'active', '{"min_txns": 6, "window_s": 600}', 'velocity: > 5 txns in 10 min'),
    ('R1', 'v2', 'candidate', '{"min_txns": 8, "window_s": 600}', 'velocity: > 7 txns in 10 min'),
    ('R2', 'v1', 'active', '{"band_low": 45000, "band_high": 49999.99, "min_txns": 3, "window_s": 86400}',
     'structuring: >= 3 txns of 45,000-49,999 in 24 h'),
    ('R2', 'v2', 'candidate', '{"band_low": 40000, "band_high": 49999.99, "min_txns": 3, "window_s": 86400}',
     'structuring: >= 3 txns of 40,000-49,999 in 24 h'),
    ('R3', 'v1', 'active', '{"min_km": 500, "window_s": 3600}', 'geo-impossible: > 500 km within 60 min'),
    ('R3', 'v2', 'candidate', '{"min_km": 1000, "window_s": 3600}', 'geo-impossible: > 1,000 km within 60 min'),
    ('R4', 'v1', 'active', '{"multiple": 5, "lookback_s": 2592000, "min_prior": 3}',
     'first payment to a new payee > 5x the 30-day median'),
    ('R4', 'v2', 'candidate', '{"multiple": 10, "lookback_s": 2592000, "min_prior": 3}',
     'first payment to a new payee > 10x the 30-day median');
GRANT SELECT ON governance.rule_versions TO batch_writer, analyst, investigator, approver;
