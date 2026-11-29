# AGENTS.md — rules for every agent session in this repo

`SPEC.md` is the source of truth. Do not change its scope; if something in it is wrong or impossible, write the
problem and your decision in `PROGRESS.md` and in an ADR, then continue.

## How to work
1. Read `SPEC.md` and `PROGRESS.md` first. Resume from the first milestone not marked DONE.
2. Work milestones in order. Before marking one DONE, run its acceptance tests and confirm CI is green on the pushed commit.
3. Never mark something DONE that you did not see pass. If a test is flaky, fix the cause; do not add retries or skips to make it pass.
4. Timebox each milestone (see SPEC). When the timebox is hit, take the listed fallback, record it in an ADR, move on.
5. You are running unattended. Do not stop to ask questions. Make the most defensible choice, record it in
   `PROGRESS.md` under "Decisions", and continue.
6. Stop only when: M0–M6 are DONE (then do stretch items), or you are blocked by something no fallback covers —
   then write a clear "BLOCKED" section in `PROGRESS.md` with what you tried.

## PROGRESS.md format
```
## Status
M0 DONE (commit abc123, CI run link) | M1 IN PROGRESS | ...
## Decisions
- <date time> <decision> — <why> (ADR-00N if significant)
## Known issues
## Time log
```
Update it at every milestone boundary and at least every ~60 minutes of work.

## Cloud-session specifics
- Work on the branch this session was given. Never push to `main`, never force-push. CI runs on every branch.
- Check CI with `gh run list --branch "$(git branch --show-current)" --limit 5` and `gh run view <id> --log-failed`.
  `gh pr` / `gh issue` use GraphQL and are blocked here — use `gh api` (REST) if you need more.
- Commands time out; run `docker compose up -d`, long tests and CI polling as background commands and poll them.
- The VM has 4 vCPU / 16 GB. Bring up only the compose profiles a test needs; `docker compose down -v` after e2e runs.
- A Stop hook (`.claude/hooks/keep-going.sh`) will refuse to let you end your turn until `PROGRESS.md` contains
  `## FINAL SUMMARY` or `## BLOCKED`. Add `## FINAL SUMMARY` only when M0–M6 are DONE and stretch items are done
  or abandoned with reasons. Add `## BLOCKED` only for a real blocker no fallback covers. Never add either just to stop.
- Avoid actions an auto-mode safety check would block (piping remote scripts into a shell, editing files outside the
  repo, deleting git history). Three blocks in a row pause the session until a human approves.

## Code rules
- Lean beats complete. Hand-written Python + SQL ≤ 5,000 lines. Prefer deleting code to adding abstraction.
- Async where I/O-bound (API, generator). Type hints everywhere; `ruff` clean.
- Pin versions. No `latest` image tags.
- Tests: unit tests for pure logic (rules, tokenisation, audit chain); e2e tests for anything that crosses a container boundary.
- Hand-crafted test fixtures must have a one-line comment explaining why each expected alert/row exists.
- Commit small, message prefix `M<n>:`. Push after each green step so progress is visible.

## Safety
- No secrets in the repo. Dev-only keys go in `.env.example` and are clearly labelled as such.
- Synthetic data only (SPEC C5).
- Do not delete or rewrite git history. Do not force-push.
- Do not touch anything outside this repository.
