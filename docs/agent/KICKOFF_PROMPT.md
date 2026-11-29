Paste this as the first message of a Claude Code cloud session on the `txn-sentinel` repo (auto mode, Opus).

---

You are building `txn-sentinel` end to end, unattended, over the next ~24 hours. I will not be available to answer
questions or approve anything.

1. Read `SPEC.md` and `AGENTS.md` in full. They are binding. `SPEC.md` is the scope; `AGENTS.md` is how you work.
2. Create `PROGRESS.md` in the format AGENTS.md gives, then start M0.
3. Work milestones M0 → M6 in order on this session's branch (never `main`). A milestone is DONE only when its
   acceptance tests pass locally AND the GitHub Actions run on the pushed commit is green. Check CI with
   `gh run list --branch <your branch>` / `gh run view --log-failed` before marking DONE.
4. Respect the timeboxes and fallbacks. Getting all of M0–M6 green with honest docs is worth far more than a
   perfect M2 and nothing after it.
5. Use subagents for independent work where it saves time (for example: writing ADRs while CI runs, or writing dbt
   models while the Flink jobs are being debugged), but you own integration and the final state.
6. Keep the codebase lean (SPEC C4). Before finishing each milestone, run `scripts/loc.sh` (create it in M0) and
   record the line count in PROGRESS.md.
7. When M0–M6 are DONE, do the stretch items in the listed order. When you finish or stop, leave PROGRESS.md with
   a `## FINAL SUMMARY` section: what works, what doesn't, what you'd do next, and total line count.
   A Stop hook will not let you end your turn before that section (or a genuine `## BLOCKED` section) exists.

Do not stop early to report progress to me. Keep going until the stop conditions in AGENTS.md are met.
