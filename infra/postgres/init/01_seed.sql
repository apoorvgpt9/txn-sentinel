-- Deterministic synthetic seed: 2,000 customers, 3,000 accounts, KYC history with tier changes over time.
SELECT setseed(0.42);

INSERT INTO core.ref_cities (city, lat, lon) VALUES
    ('Mumbai', 19.0760, 72.8777), ('Delhi', 28.6139, 77.2090), ('Bengaluru', 12.9716, 77.5946),
    ('Chennai', 13.0827, 80.2707), ('Kolkata', 22.5726, 88.3639), ('Hyderabad', 17.3850, 78.4867),
    ('Pune', 18.5204, 73.8567), ('Ahmedabad', 23.0225, 72.5714), ('Jaipur', 26.9124, 75.7873),
    ('Lucknow', 26.8467, 80.9462), ('Kochi', 9.9312, 76.2673), ('Guwahati', 26.1445, 91.7362);

INSERT INTO core.customers (customer_id, full_name, phone, home_city, kyc_tier, created_at, updated_at)
SELECT 'CUST-' || lpad(i::text, 6, '0'),
       'Customer ' || lpad(i::text, 6, '0'),
       '+91-00000-' || lpad((i % 100000)::text, 5, '0'),
       (ARRAY['Mumbai', 'Delhi', 'Bengaluru', 'Chennai', 'Kolkata', 'Hyderabad',
              'Pune', 'Ahmedabad', 'Jaipur', 'Lucknow', 'Kochi', 'Guwahati'])[1 + i % 12],
       'MIN', ts, ts
FROM (SELECT i, timestamptz '2023-01-01 00:00:00+00' + random() * interval '700 days' AS ts
      FROM generate_series(1, 2000) AS i) AS s;

-- Every customer onboards at MIN; most complete full KYC; some escalate to ENHANCED; some lapse back to MIN.
INSERT INTO core.kyc_history (customer_id, kyc_tier, valid_from, reason)
SELECT customer_id, 'MIN', created_at, 'onboarding' FROM core.customers ORDER BY customer_id;

INSERT INTO core.kyc_history (customer_id, kyc_tier, valid_from, reason)
SELECT customer_id, 'FULL', created_at + (1 + random() * 90) * interval '1 day', 'full_kyc_completed'
FROM core.customers WHERE random() < 0.85 ORDER BY customer_id;

INSERT INTO core.kyc_history (customer_id, kyc_tier, valid_from, reason)
SELECT customer_id, 'ENHANCED', valid_from + (30 + random() * 200) * interval '1 day', 'edd_high_risk'
FROM core.kyc_history WHERE kyc_tier = 'FULL' AND random() < 0.10 ORDER BY customer_id;

INSERT INTO core.kyc_history (customer_id, kyc_tier, valid_from, reason)
SELECT customer_id, 'MIN', valid_from + (300 + random() * 300) * interval '1 day', 'rekyc_lapsed'
FROM core.kyc_history WHERE kyc_tier = 'FULL' AND random() < 0.05 ORDER BY customer_id;

UPDATE core.customers c
SET kyc_tier = l.kyc_tier, updated_at = l.valid_from
FROM (SELECT DISTINCT ON (customer_id) customer_id, kyc_tier, valid_from
      FROM core.kyc_history ORDER BY customer_id, valid_from DESC) AS l
WHERE l.customer_id = c.customer_id;

-- 3,000 accounts: one per customer plus 1,000 second accounts. Every 20th account is a business CURRENT
-- account; those carry most of the generator's volume and are outside the retail AML scenarios (ADR-009).
INSERT INTO core.accounts (account_id, customer_id, account_type, opened_at, updated_at)
SELECT 'ACC-' || lpad(i::text, 7, '0'),
       c.customer_id,
       CASE WHEN i % 20 = 0 THEN 'CURRENT' ELSE 'SAVINGS' END,
       c.created_at + random() * interval '30 days',
       c.created_at
FROM generate_series(1, 3000) AS i
JOIN core.customers c
  ON c.customer_id = 'CUST-' || lpad((CASE WHEN i <= 2000 THEN i ELSE 1 + (i * 7919) % 2000 END)::text, 6, '0');

-- From here on the core system logs every KYC tier it assigns: on onboarding and on every change.
CREATE FUNCTION core.log_kyc_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.kyc_tier IS DISTINCT FROM OLD.kyc_tier THEN
        NEW.updated_at := now();
        INSERT INTO core.kyc_history (customer_id, kyc_tier, valid_from, reason)
        VALUES (NEW.customer_id, NEW.kyc_tier, NEW.updated_at, 'tier_change');
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER customers_kyc_change BEFORE UPDATE OF kyc_tier ON core.customers
    FOR EACH ROW EXECUTE FUNCTION core.log_kyc_change();

CREATE FUNCTION core.log_kyc_onboarding() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO core.kyc_history (customer_id, kyc_tier, valid_from, reason)
    VALUES (NEW.customer_id, NEW.kyc_tier, NEW.updated_at, 'onboarding');
    RETURN NULL;
END $$;
CREATE TRIGGER customers_kyc_onboarding AFTER INSERT ON core.customers
    FOR EACH ROW EXECUTE FUNCTION core.log_kyc_onboarding();
