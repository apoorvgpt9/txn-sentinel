# ADR-007: Hash-chained, append-only audit log

## Status
Accepted

## Context
SPEC M3 requires an append-only `audit_log`, hash-chained so tampering is detectable, with a `verify_audit_chain`
check. Every case transition (opened, proposed, closed) and every PII detokenisation must leave a record. Auditors and
the regulator need to see what happened, and also evidence that the trail itself was not edited afterwards.

## Options considered
- **A plain table protected by grants.** Pros: trivial. Cons: an owner or superuser can edit it silently.
- **A hash chain in Postgres, with immutability triggers and a verifier.** Pros: written in the same transaction as
  the action, and cheap. Cons: it detects tampering rather than preventing it, it serialises writers, and tail
  truncation is invisible without an external anchor.
- **External WORM storage or a ledger database.** Pros: stronger immutability. Cons: not local-first, and a second
  write path outside the case transaction.
- **pgaudit or server logs.** Cons: they record SQL, not business events, and host administrators can edit them.

## Decision
The in-Postgres hash chain, in [governance.sql](../../infra/postgres/init/sql/governance.sql):
- **Chaining.** A `BEFORE INSERT` trigger on `case_mgmt.audit_log` takes `pg_advisory_xact_lock` and reads the latest
  `row_hash`. It assigns `seq` and `at = clock_timestamp()`, sets `prev_hash` (`GENESIS` for the first row), and
  computes `row_hash = sha256(prev|seq|epoch-microseconds(at)|actor|action|entity|payload::text)`.
  - Epoch microseconds make the hash independent of the session's `TimeZone`.
  - Values supplied by the caller for these columns are overwritten.
  - The lock makes chain order equal `seq` order under concurrent writers.
- **Append-only.** `BEFORE UPDATE/DELETE` and `BEFORE TRUNCATE` triggers raise, even for the owner.
- **One writer.** Only `case_mgmt.audit()` writes. It is `SECURITY DEFINER`, revoked from PUBLIC, and called by the
  `cases_audit` trigger and by `governance.detokenise()`. Human roles have `SELECT` only.
- **Two verifiers.** `verify_audit_chain()` in PL/pgSQL, plus an independent Python recomputation in
  [governance.py](../../src/sentinel/governance.py). `GET /audit/verify` in [api.py](../../src/sentinel/api.py) returns
  both results.

## Consequences
- Editing a row breaks its hash, and recomputing that hash breaks the next row's link. Both cases are
  [unit-tested](../../tests/unit/test_governance.py). In the [e2e test](../../tests/e2e/test_m3_case_mgmt.py), a
  superuser disables the guard trigger and edits one payload; both verifiers then name the exact `seq`.
- **Undetectable today:**
  - a superuser rewriting the whole suffix from the tampered row on, recomputing every hash;
  - deleting the last k rows, which leaves a valid, shorter chain.

  Both need an anchor outside the database. Periodically (say, every batch run), publish the head `(seq, row_hash)` to
  storage the DB administrators cannot modify: S3 Object Lock in compliance mode, a log owned by another team, or an
  RFC 3161 timestamp. Verification then also checks that every anchored pair is still present. That detects both
  attacks back to the last anchor.
- The advisory lock is held until commit, so audited transactions serialise. That is fine at case-management rates,
  but one slow case transaction delays every other audited action.
- The Python verifier is independent of the SQL function, not of the database. It trusts the exported rows and
  Postgres's canonical `jsonb` text.
- Verification is a full O(n) scan.

## What changes at 100x scale
- Case actions and detokenisations scale with alert volume, and one global chain behind one lock becomes the
  bottleneck. The fix is per-partition chains (by day, or by entity hash) with a periodic Merkle root over the chain
  heads, anchored externally.
- Verification becomes incremental, from the last anchor.
- CDC on `audit_log` streams rows into WORM object storage for multi-year retention. Postgres keeps the hot window.
- Anchors are signed with a KMS key, and the verifier runs under an identity separate from the DB administrators.
