"""Pure governance logic mirrored from Postgres: HMAC tokenisation and an independent audit-chain verifier.

The DB is the system of record (triggers compute both); these let an auditor check the DB's work from outside
it, e.g. if someone with superuser rights replaced verify_audit_chain().
"""

import hashlib
import hmac
from collections.abc import Iterable
from typing import NamedTuple


def tokenise(kind: str, value: str, key: bytes) -> str:
    """Must match governance.tokenise() in Postgres."""
    return "tok_" + hmac.new(key, f"{kind}:{value}".encode(), hashlib.sha256).hexdigest()[:32]


class AuditRow(NamedTuple):
    seq: int
    at_us: int  # epoch microseconds
    actor: str
    action: str
    entity: str
    payload: str  # jsonb canonical text (payload::text)
    prev_hash: str
    row_hash: str


def audit_hash(prev: str, r: AuditRow) -> str:
    """Must match case_mgmt.audit_hash() in Postgres."""
    raw = "|".join([prev, str(r.seq), str(r.at_us), r.actor, r.action, r.entity, r.payload])
    return hashlib.sha256(raw.encode()).hexdigest()


def verify_chain(rows: Iterable[AuditRow]) -> tuple[bool, int, int | None]:
    """Returns (ok, rows_checked, first_bad_seq). Rows must be in seq order."""
    prev, n = "GENESIS", 0
    for r in rows:
        n += 1
        if r.prev_hash != prev or r.row_hash != audit_hash(prev, r):
            return False, n, r.seq
        prev = r.row_hash
    return True, n, None


AUDIT_EXPORT_SQL = """
    select seq, (extract(epoch from at) * 1000000)::bigint, actor, action, entity, payload::text,
           prev_hash, row_hash
    from case_mgmt.audit_log order by seq
"""
