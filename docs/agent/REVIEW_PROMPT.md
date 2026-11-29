Paste this into a NEW Claude Code cloud session on `txn-sentinel` after the build session finishes
(fresh context on purpose — the reviewer must not have seen the work being produced).

---

You are an independent reviewer for `txn-sentinel`. Someone else built it unattended. Assume they cut corners.
Write your findings to `docs/REVIEW.md` on a branch `review-1` and open a PR. Do not fix things in the same PR
except trivially wrong docs; list fixes as a prioritised checklist instead.

Check, with evidence (file + line, command output):
1. **Claims vs reality.** Clone fresh, run `make up && make demo && make e2e`. Does every acceptance criterion in
   SPEC.md actually hold? Mark each PASS / FAIL / PARTIAL.
2. **Tests that don't test.** Find tests that would pass if the feature were broken: asserts on mocks only, skipped
   tests, retries masking flakiness, expected values produced by running the code under test.
3. **Streaming correctness.** Is the KYC join really event-time? Are late events handled as claimed? Can a replay
   duplicate alerts? Try it.
4. **Governance claims.** Try to approve your own case. Try to detokenise as analyst. Tamper an audit row and run the check.
5. **Docs honesty.** Every number in README/DESIGN/INTERVIEW: measured or labelled estimate? Every ADR: does the
   code match the decision? Any answer in INTERVIEW.md that would collapse under one follow-up question?
6. **Leanness.** Line count vs the 5,000 budget; dead code; abstractions with one caller.
7. **Interview risk.** The 5 questions a Principal-level interviewer would ask that this repo answers worst, and what
   would fix each.

End `docs/REVIEW.md` with a verdict: would you put this repo on a resume for a Principal Data Engineer role today? Yes / Not yet (and the 3 fixes that would change it).
