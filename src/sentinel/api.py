"""Case-management API: list cases, propose / approve dispositions, detokenise PII (investigators only).

Identity comes from the X-User header (demo only: no auth provider, a SPEC non-goal). Authorisation is NOT
done here: each request runs in Postgres under SET ROLE <the user's role>, column grants decide what may change,
and the workflow trigger enforces maker != checker. The API only maps DB errors to HTTP codes.
"""

import html
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Annotated, Literal

import psycopg
from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import HTMLResponse
from prometheus_client import make_asgi_app
from psycopg import errors, sql
from psycopg.rows import dict_row, tuple_row
from pydantic import BaseModel

from sentinel import settings
from sentinel.governance import AUDIT_EXPORT_SQL, AuditRow, verify_chain

app = FastAPI(title="txn-sentinel case management")
app.mount("/metrics", make_asgi_app())
# Preferred DB role per action; a user lacking it runs under their own role and the DB refuses.
ACTION_ROLE = {
    "view": "analyst",
    "propose": "investigator",
    "approve": "approver",
    "detokenise": "investigator",
}
User = Annotated[str, Header(alias="X-User")]


class Proposal(BaseModel):
    disposition: Literal["CONFIRMED_FRAUD", "FALSE_POSITIVE", "STR_FILED"]
    note: str = ""


@asynccontextmanager
async def db_as(user: str, action: str) -> AsyncIterator[psycopg.AsyncConnection]:
    async with await psycopg.AsyncConnection.connect(
        settings.pg_dsn("case_api"), autocommit=True, row_factory=dict_row
    ) as conn:
        cur = await conn.execute("select roles from case_mgmt.app_users where user_id = %s", (user,))
        row = await cur.fetchone()
        if row is None:
            raise HTTPException(401, f"unknown user {user!r}")
        wanted = ACTION_ROLE[action]
        role = wanted if wanted in row["roles"] or action == "view" else row["roles"][0]
        await conn.execute(sql.SQL("set role {}").format(sql.Identifier(role)))
        await conn.execute("select set_config('app.user_id', %s, false)", (user,))
        try:
            yield conn
        except errors.InsufficientPrivilege as e:
            raise HTTPException(403, e.diag.message_primary) from e
        except errors.CheckViolation as e:
            raise HTTPException(409, e.diag.message_primary) from e


async def fetch(user: str, query: str, params: tuple = ()) -> list[dict]:
    async with db_as(user, "view") as conn:
        return await (await conn.execute(query, params)).fetchall()


@app.get("/healthz")
async def healthz() -> dict:
    return {"ok": True}


@app.get("/cases")
async def list_cases(x_user: User, status: str = "OPEN", limit: int = 100) -> list[dict]:
    return await fetch(
        x_user,
        "select * from case_mgmt.v_cases where status = %s order by detected_at desc limit %s",
        (status, limit),
    )


@app.post("/cases/{case_id}/propose")
async def propose(case_id: int, body: Proposal, x_user: User) -> dict:
    async with db_as(x_user, "propose") as conn:
        cur = await conn.execute(
            """update case_mgmt.cases set status = 'PROPOSED', proposed_disposition = %s, proposal_note = %s,
               proposed_by = %s where case_id = %s and status = 'OPEN' returning case_id, status, proposed_by""",
            (body.disposition, body.note, x_user, case_id),
        )
        return await one(cur, case_id, "OPEN")


@app.post("/cases/{case_id}/approve")
async def approve(case_id: int, x_user: User) -> dict:
    async with db_as(x_user, "approve") as conn:
        cur = await conn.execute(
            """update case_mgmt.cases set status = 'CLOSED', approved_by = %s
               where case_id = %s and status = 'PROPOSED' returning case_id, status, final_disposition, approved_by""",
            (x_user, case_id),
        )
        return await one(cur, case_id, "PROPOSED")


async def one(cur: psycopg.AsyncCursor, case_id: int, expected: str) -> dict:
    row = await cur.fetchone()
    if row is None:
        raise HTTPException(409, f"case {case_id} not found or not {expected}")
    return row


@app.get("/customers/{customer_id}/pii")
async def customer_pii(customer_id: str, x_user: User) -> dict:
    async with db_as(x_user, "detokenise") as conn:
        cur = await conn.execute(
            """select governance.detokenise(name_token) as name, governance.detokenise(phone_token) as phone
               from (select distinct name_token, phone_token from case_mgmt.v_cases where customer_id = %s) t""",
            (customer_id,),
        )
        row = await cur.fetchone()
        if row is None:
            raise HTTPException(404, "no case for this customer")
        return row


@app.get("/audit/verify")
async def audit_verify(x_user: User) -> dict:
    """Both the in-DB verifier and an independent Python re-computation of the hash chain."""
    async with db_as(x_user, "view") as conn:
        db = await (await conn.execute("select * from case_mgmt.verify_audit_chain()")).fetchone()
        cur = conn.cursor(row_factory=tuple_row)
        rows = [AuditRow(*r) for r in await (await cur.execute(AUDIT_EXPORT_SQL)).fetchall()]
    ok, n, bad = verify_chain(rows)
    return {"db": db, "independent": {"ok": ok, "rows_checked": n, "first_bad_seq": bad}}


@app.get("/", response_class=HTMLResponse)
async def page(user: str = "analyst1") -> str:
    rows = await fetch(
        user, "select * from case_mgmt.v_cases where status <> 'CLOSED' order by detected_at desc limit 200"
    )
    cols = ["case_id", "status", "severity", "rule_id", "account_id", "name_token", "detected_at", "details"]
    body = "".join("<tr>" + "".join(f"<td>{html.escape(str(r[c]))}</td>" for c in cols) + "</tr>" for r in rows)
    return (
        "<!doctype html><title>txn-sentinel cases</title>"
        "<style>body{font-family:sans-serif}td,th{padding:2px 8px;border-bottom:1px solid #ddd}</style>"
        f"<h1>Open cases ({len(rows)}) - viewing as {html.escape(user)}</h1>"
        "<p>Actions: POST /cases/{id}/propose and /cases/{id}/approve with header X-User. "
        "PII is shown as tokens; investigators can call GET /customers/{id}/pii (audited).</p>"
        f"<table><tr>{''.join(f'<th>{c}</th>' for c in cols)}</tr>{body}</table>"
    )
