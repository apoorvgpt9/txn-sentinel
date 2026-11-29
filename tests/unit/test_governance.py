from sentinel.governance import AuditRow, audit_hash, tokenise, verify_chain

KEY = b"unit-test-key"


def test_tokens_are_deterministic_keyed_and_domain_separated():
    t = tokenise("name", "Customer 000001", KEY)
    assert t == tokenise("name", "Customer 000001", KEY) and t.startswith("tok_") and len(t) == 36
    assert t != tokenise("name", "Customer 000001", b"other-key")  # keyed: no key, no dictionary attack
    assert t != tokenise("phone", "Customer 000001", KEY)  # same value, different field -> different token
    assert "000001" not in t


def chain(n):
    rows, prev = [], "GENESIS"
    for i in range(1, n + 1):
        r = AuditRow(i, 1_800_000_000_000_000 + i, "investigator1", "case_proposed", f"case:{i}", '{"a": 1}', prev, "")
        r = r._replace(row_hash=audit_hash(prev, r))
        rows.append(r)
        prev = r.row_hash
    return rows


def test_intact_chain_verifies():
    assert verify_chain(chain(5)) == (True, 5, None)
    assert verify_chain([]) == (True, 0, None)


def test_tampering_any_field_is_detected_at_that_row():
    rows = chain(5)
    for field, value in [("payload", '{"a": 2}'), ("actor", "approver1"), ("at_us", 1), ("action", "x")]:
        bad = rows.copy()
        bad[2] = bad[2]._replace(**{field: value})
        assert verify_chain(bad) == (False, 3, 3)


def test_deleting_or_reordering_rows_is_detected():
    rows = chain(5)
    assert verify_chain(rows[:2] + rows[3:]) == (False, 3, 4)  # row 3 deleted: row 4's prev_hash no longer links
    assert verify_chain([rows[1], rows[0], *rows[2:]])[0] is False


def test_recomputing_a_tampered_rows_hash_still_breaks_the_next_link():
    rows = chain(5)
    forged = rows[2]._replace(payload='{"a": 9}')
    rows[2] = forged._replace(row_hash=audit_hash(forged.prev_hash, forged))
    assert verify_chain(rows) == (False, 4, 4)
