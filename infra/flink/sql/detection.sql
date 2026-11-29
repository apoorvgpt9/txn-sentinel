-- txn-sentinel streaming detection: one Flink job (statement set) that
--   1. routes events behind the watermark to txns.late (never dropped silently),
--   2. enriches on-time txns with account + KYC tier AS OF EVENT TIME (event-time temporal join on CDC),
--   3. evaluates retail AML scenarios R1-R4 and writes idempotent alerts to alerts.v1.
-- Labels (is_injected_fraud, injected_pattern) are deliberately NOT declared, so rules cannot read them.

SET 'pipeline.name' = 'txn-sentinel-detection';
SET 'table.local-time-zone' = 'UTC';
-- An idle partition or a quiet CDC topic must not stall event time for everyone else.
SET 'table.exec.source.idle-timeout' = '5 s';

CREATE TEMPORARY FUNCTION MEDIAN AS 'sentinel.Median' LANGUAGE JAVA;

CREATE TABLE txns_raw (
    txn_id      STRING,
    event_ts    BIGINT,
    account_id  STRING,
    channel     STRING,
    amount      DECIMAL(12, 2),
    currency    STRING,
    payee_id    STRING,
    city        STRING,
    lat         DOUBLE,
    lon         DOUBLE,
    device_id   STRING,
    card_masked STRING,
    -- A record without event time sorts at epoch 0, i.e. it is maximally late and lands in txns.late.
    event_time AS TO_TIMESTAMP_LTZ(COALESCE(event_ts, 0), 3),
    -- 5 s bounded out-of-orderness: the alert-latency SLO (p95 < 10 s) sets this bound (ADR-011).
    WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'txns.raw',
    'properties.bootstrap.servers' = 'redpanda:9092',
    'properties.group.id' = 'flink-detection',
    'scan.startup.mode' = 'group-offsets',
    'properties.auto.offset.reset' = 'earliest',
    'format' = 'json',
    'json.ignore-parse-errors' = 'true'
);

-- Versioned tables from Debezium CDC. Version time = commit time in Postgres (source.ts_ms).
CREATE TABLE accounts_cdc (
    account_id   STRING,
    customer_id  STRING,
    account_type STRING,
    status       STRING,
    changed_at   TIMESTAMP_LTZ(3) METADATA FROM 'value.source.timestamp' VIRTUAL,
    PRIMARY KEY (account_id) NOT ENFORCED,
    WATERMARK FOR changed_at AS changed_at
) WITH (
    'connector' = 'kafka',
    'topic' = 'cdc.accounts',
    'properties.bootstrap.servers' = 'redpanda:9092',
    'properties.group.id' = 'flink-detection',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'debezium-json'
);

CREATE TABLE customers_cdc (
    customer_id STRING,
    kyc_tier    STRING,
    changed_at  TIMESTAMP_LTZ(3) METADATA FROM 'value.source.timestamp' VIRTUAL,
    PRIMARY KEY (customer_id) NOT ENFORCED,
    WATERMARK FOR changed_at AS changed_at
) WITH (
    'connector' = 'kafka',
    'topic' = 'cdc.customers',
    'properties.bootstrap.servers' = 'redpanda:9092',
    'properties.group.id' = 'flink-detection',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'debezium-json'
);

CREATE TABLE txns_late (
    txn_id       STRING,
    event_ts     BIGINT,
    account_id   STRING,
    amount       DECIMAL(12, 2),
    payee_id     STRING,
    city         STRING,
    watermark_at TIMESTAMP_LTZ(3),
    late_by_s    INT
) WITH (
    'connector' = 'kafka',
    'topic' = 'txns.late',
    'properties.bootstrap.servers' = 'redpanda:9092',
    'format' = 'json',
    'json.timestamp-format.standard' = 'ISO-8601'
);

CREATE TABLE txns_enriched (
    txn_id       STRING,
    event_ts     BIGINT,
    account_id   STRING,
    customer_id  STRING,
    account_type STRING,
    kyc_tier     STRING,
    channel      STRING,
    amount       DECIMAL(12, 2),
    payee_id     STRING,
    city         STRING,
    lat          DOUBLE,
    lon          DOUBLE,
    device_id    STRING,
    card_masked  STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'txns.enriched',
    'properties.bootstrap.servers' = 'redpanda:9092',
    'key.format' = 'raw',
    'key.fields' = 'account_id',
    'value.format' = 'json',
    'value.fields-include' = 'ALL'
);

-- At-least-once delivery; alert_id is a content hash, so duplicates collapse in the idempotent sink (ADR-008).
CREATE TABLE alerts (
    alert_id         STRING,
    rule_id          STRING,
    rule_version     STRING,
    severity         STRING,
    account_id       STRING,
    customer_id      STRING,
    kyc_tier         STRING,
    evidence_txn_ids ARRAY<STRING>,
    first_event_time TIMESTAMP_LTZ(3),
    last_event_time  TIMESTAMP_LTZ(3),
    detected_at      TIMESTAMP_LTZ(3),
    details          STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'alerts.v1',
    'properties.bootstrap.servers' = 'redpanda:9092',
    'key.format' = 'raw',
    'key.fields' = 'alert_id',
    'value.format' = 'json',
    'value.fields-include' = 'ALL',
    'value.json.timestamp-format.standard' = 'ISO-8601'
);

CREATE TEMPORARY VIEW txns_on_time AS
SELECT * FROM txns_raw
WHERE CURRENT_WATERMARK(event_time) IS NULL OR event_time >= CURRENT_WATERMARK(event_time);

CREATE TEMPORARY VIEW enriched AS
SELECT t.txn_id, t.event_ts, t.event_time, t.account_id, a.customer_id,
       COALESCE(a.account_type, 'UNKNOWN') AS account_type, COALESCE(c.kyc_tier, 'UNKNOWN') AS kyc_tier,
       t.channel, t.amount, t.payee_id, t.city, t.lat, t.lon, t.device_id, t.card_masked
FROM txns_on_time AS t
LEFT JOIN accounts_cdc FOR SYSTEM_TIME AS OF t.event_time AS a ON t.account_id = a.account_id
LEFT JOIN customers_cdc FOR SYSTEM_TIME AS OF t.event_time AS c ON a.customer_id = c.customer_id;

-- R1-R4 are retail scenarios; business CURRENT accounts need their own thresholds (ADR-009).
CREATE TEMPORARY VIEW retail AS
SELECT * FROM enriched WHERE account_type = 'SAVINGS';

-- R1 velocity: more than 5 txns on one account within 10 minutes (6 consecutive rows inside the interval).
CREATE TEMPORARY VIEW r1 AS
SELECT 'R1' AS rule_id, 'v1' AS rule_version, account_id, customer_id, kyc_tier, evidence, evidence_key,
       first_t, last_t, CAST(NULL AS STRING) AS details
FROM retail MATCH_RECOGNIZE (
    PARTITION BY account_id ORDER BY event_time
    MEASURES LAST(A.customer_id) AS customer_id, LAST(A.kyc_tier) AS kyc_tier,
             ARRAY[FIRST(A.txn_id, 0), FIRST(A.txn_id, 1), FIRST(A.txn_id, 2),
                   FIRST(A.txn_id, 3), FIRST(A.txn_id, 4), FIRST(A.txn_id, 5)] AS evidence,
             CONCAT_WS(',', FIRST(A.txn_id, 0), FIRST(A.txn_id, 1), FIRST(A.txn_id, 2),
                       FIRST(A.txn_id, 3), FIRST(A.txn_id, 4), FIRST(A.txn_id, 5)) AS evidence_key,
             FIRST(A.event_ts) AS first_t, LAST(A.event_ts) AS last_t
    ONE ROW PER MATCH
    AFTER MATCH SKIP PAST LAST ROW
    PATTERN (A{6}) WITHIN INTERVAL '10' MINUTE
    DEFINE A AS A.amount > 0
);

-- R2 structuring: at least 3 txns of INR 45,000-49,999 on one account within 24 hours.
CREATE TEMPORARY VIEW r2 AS
SELECT 'R2' AS rule_id, 'v1' AS rule_version, account_id, customer_id, kyc_tier, evidence, evidence_key,
       first_t, last_t, CONCAT('total=', CAST(total AS STRING)) AS details
FROM (SELECT * FROM retail WHERE amount BETWEEN 45000 AND 49999.99) MATCH_RECOGNIZE (
    PARTITION BY account_id ORDER BY event_time
    MEASURES LAST(S.customer_id) AS customer_id, LAST(S.kyc_tier) AS kyc_tier,
             ARRAY[FIRST(S.txn_id, 0), FIRST(S.txn_id, 1), FIRST(S.txn_id, 2)] AS evidence,
             CONCAT_WS(',', FIRST(S.txn_id, 0), FIRST(S.txn_id, 1), FIRST(S.txn_id, 2)) AS evidence_key,
             FIRST(S.event_ts) AS first_t, LAST(S.event_ts) AS last_t, SUM(S.amount) AS total
    ONE ROW PER MATCH
    AFTER MATCH SKIP PAST LAST ROW
    PATTERN (S{3}) WITHIN INTERVAL '24' HOUR
    DEFINE S AS S.amount >= 45000
);

-- R3 geo-impossible: consecutive txns from places > 500 km apart within 60 minutes (haversine, km).
CREATE TEMPORARY VIEW r3 AS
SELECT 'R3' AS rule_id, 'v1' AS rule_version, account_id, customer_id, kyc_tier, evidence, evidence_key,
       first_t, last_t, CONCAT(city_a, '->', city_b) AS details
FROM retail MATCH_RECOGNIZE (
    PARTITION BY account_id ORDER BY event_time
    MEASURES LAST(B.customer_id) AS customer_id, LAST(B.kyc_tier) AS kyc_tier,
             ARRAY[A.txn_id, B.txn_id] AS evidence, CONCAT_WS(',', A.txn_id, B.txn_id) AS evidence_key,
             A.event_ts AS first_t, B.event_ts AS last_t,
             A.city AS city_a, B.city AS city_b
    ONE ROW PER MATCH
    AFTER MATCH SKIP PAST LAST ROW
    PATTERN (A B) WITHIN INTERVAL '60' MINUTE
    DEFINE B AS 2 * 6371 * ASIN(SQRT(
        POWER(SIN(RADIANS(B.lat - A.lat) / 2), 2)
        + COS(RADIANS(A.lat)) * COS(RADIANS(B.lat)) * POWER(SIN(RADIANS(B.lon - A.lon) / 2), 2))) > 500
);

-- R4 large first payment to a new payee: first-ever txn to this payee AND amount > 5x the account's
-- 30-day median (window includes the current row; needs >= 3 prior txns so the median means something).
CREATE TEMPORARY VIEW r4_payee AS
SELECT *, COUNT(*) OVER (PARTITION BY account_id, payee_id ORDER BY event_time
                         ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS payee_seq
FROM retail;

CREATE TEMPORARY VIEW r4_stats AS
SELECT *, MEDIAN(CAST(amount AS DOUBLE)) OVER w AS median_30d, COUNT(*) OVER w AS n_30d
FROM r4_payee
WINDOW w AS (PARTITION BY account_id ORDER BY event_time
             RANGE BETWEEN INTERVAL '30' DAY PRECEDING AND CURRENT ROW);

CREATE TEMPORARY VIEW r4 AS
SELECT 'R4' AS rule_id, 'v1' AS rule_version, account_id, customer_id, kyc_tier, ARRAY[txn_id] AS evidence,
       txn_id AS evidence_key, event_ts AS first_t, event_ts AS last_t,
       CONCAT('amount=', CAST(amount AS STRING), ' median_30d=', CAST(ROUND(median_30d, 2) AS STRING)) AS details
FROM r4_stats
WHERE payee_seq = 1 AND n_30d >= 4 AND CAST(amount AS DOUBLE) > 5 * median_30d;

CREATE TEMPORARY VIEW all_alerts AS
SELECT * FROM r1 UNION ALL SELECT * FROM r2 UNION ALL SELECT * FROM r3 UNION ALL SELECT * FROM r4;

EXECUTE STATEMENT SET
BEGIN

INSERT INTO txns_late
SELECT txn_id, event_ts, account_id, amount, payee_id, city, CURRENT_WATERMARK(event_time),
       TIMESTAMPDIFF(SECOND, event_time, CURRENT_WATERMARK(event_time)) + 5
FROM txns_raw
WHERE event_time < CURRENT_WATERMARK(event_time);

INSERT INTO txns_enriched
SELECT txn_id, event_ts, account_id, customer_id, account_type, kyc_tier, channel, amount, payee_id, city,
       lat, lon, device_id, card_masked
FROM enriched;

-- Severity: base per rule, raised one level for minimum-KYC customers. alert_id = hash(rule, version, evidence).
INSERT INTO alerts
SELECT SHA256(CONCAT_WS('|', rule_id, rule_version, evidence_key)) AS alert_id,
       rule_id, rule_version,
       CASE WHEN rule_id IN ('R2', 'R4') AND kyc_tier = 'MIN' THEN 'CRITICAL'
            WHEN rule_id IN ('R2', 'R4') OR kyc_tier = 'MIN' THEN 'HIGH'
            ELSE 'MEDIUM' END AS severity,
       account_id, customer_id, kyc_tier, evidence, TO_TIMESTAMP_LTZ(first_t, 3), TO_TIMESTAMP_LTZ(last_t, 3),
       CURRENT_TIMESTAMP, details
FROM all_alerts;

END;
