#!/usr/bin/env bash
# Stop hook: keeps the unattended build going until PROGRESS.md says it is finished or genuinely blocked.
# Exit 0 = allow the turn to end. Exit 2 = refuse; stderr is fed back to Claude as the reason.
cat > /dev/null   # hook input JSON on stdin is not needed

dir="${CLAUDE_PROJECT_DIR:-$(pwd)}"
progress="$dir/PROGRESS.md"
counter="$dir/.claude/.stop_blocks"   # gitignored
max_blocks="${KEEP_GOING_MAX:-60}"    # safety cap so a confused session can't loop forever

if [ -f "$progress" ] && grep -qE '^## (FINAL SUMMARY|BLOCKED)' "$progress"; then
  exit 0
fi

n=$(cat "$counter" 2>/dev/null || echo 0)
n=$((n + 1))
echo "$n" > "$counter"
if [ "$n" -gt "$max_blocks" ]; then
  exit 0
fi

echo "Not finished (stop attempt $n/$max_blocks). Re-read PROGRESS.md and SPEC.md, then continue with the first milestone not marked DONE. Do not ask the user anything; they are away. Only end your turn after adding '## FINAL SUMMARY' (M0-M6 DONE, stretch done or abandoned with reasons) or '## BLOCKED' (a real blocker no fallback covers) to PROGRESS.md." >&2
exit 2
