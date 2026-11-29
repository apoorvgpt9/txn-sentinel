# ADR-006: PII tokenisation at the CDC boundary

## Status
Accepted

## Context
SPEC M3 requires:
- customer name and phone tokenised at ingest with a deterministic HMAC;
- `investigator` can detokenise through a function;
- `analyst` sees tokens only.

Nothing downstream (Redpanda, Flink, the lake, marts, dashboards) needs a raw name or phone number. It needs a stable
key to join and count on. The data is synthetic (SPEC C5), but the controls are meant to be real.

## Options considered
- **Tokenise in the stream** (Debezium SMT or Flink UDF). Cons: raw PII reaches the topic, its retention and the lake
  lander first, and every consumer has to be trusted.
- **Tokenise in the source DB by trigger, and exclude the raw columns from CDC.** Pros: raw values never enter Redpanda
  or the lake; the key, vault and grants sit together. Cons: the raw values still exist in the source system.
- **Column encryption.** Cons: reversible by anyone with the key, and not joinable unless deterministic, at which point
  it is a token with worse properties.
- **Format-preserving tokenisation (FF1).** Pros: keeps the field format. Cons: needs a crypto library and a key
  service, and nothing here needs the format.

## Decision
Tokenise in the source DB ([governance.sql](../../infra/postgres/init/sql/governance.sql)):
- `governance.tokenise(kind, value)` returns `'tok_'` plus the first 32 hex characters of HMAC-SHA256(key,
  `kind:value`). `kind` separates domains, so a name and a phone with the same string get different tokens.
  [governance.py](../../src/sentinel/governance.py) mirrors it for tests.
- A `BEFORE INSERT OR UPDATE OF full_name, phone` trigger on `core.customers` fills `name_token` and `phone_token` and
  writes token to plaintext into `governance.pii_vault`.
- Debezium's `column.exclude.list` drops `full_name` and `phone`
  ([core-banking.json](../../infra/debezium/core-banking.json)). An e2e test
  ([test_m3_case_mgmt.py](../../tests/e2e/test_m3_case_mgmt.py)) asserts `cdc.customers` carries tokens only.
- `detokenise(token)` is `SECURITY DEFINER`, revoked from PUBLIC and granted only to `investigator`. Every call writes
  an audit-chain row naming the application user (ADR-007). Analysts read tokens through `case_mgmt.v_cases` and have
  no grant on `core`.
- `tokenise()` is revoked from PUBLIC. Otherwise anyone could tokenise guessed names and match them: a dictionary
  attack.
- The key is the dev-only value from `.env.example`, stored in `governance.tokenisation_key`. The table has no grants,
  so only its owner, the admin superuser, can read it.

## Consequences
- Tokens are deterministic, so case management, the lake and the marts join on the same values.
- Determinism leaks equality. Frequency analysis works (the most common token is the most common name), and so does
  linkage across any datasets tokenised with the same key. We accepted that for joinability.
- The key sits in the same database as the vault and the raw source. A superuser, or anyone holding a backup, has all
  three. This is the biggest gap between the demo and production.
- Debezium does the filtering, so raw values still cross the replication connection into the Connect worker's memory.
  A Postgres 15+ publication column list would stop them at the database.
- Tokens carry no key version, so rotating the key means re-tokenising everything downstream.
- The detokenising user is `app.user_id`, which the [API](../../src/sentinel/api.py) sets from an `X-User` header. That
  is demo-only; an auth provider is a SPEC non-goal.

## What changes at 100x scale
- The key lives in a KMS or HSM, or behind Vault's transit engine. A tokenisation service computes the HMAC, so the
  key is never a readable row. A key-version prefix (`tok_v2_...`) allows rotation.
- The vault moves to an isolated store in its own account and network. Detokenisation goes through a service with
  purpose-bound access, approval for bulk requests, rate limits and the same audit trail.
- Publication column lists keep PII off the replication stream. The set of tokenised fields comes from a DPDP Act data
  inventory.
- Erasure deletes the vault row. Key holders can still confirm a guessed value against a deterministic token, so keys
  should be scoped narrowly.
