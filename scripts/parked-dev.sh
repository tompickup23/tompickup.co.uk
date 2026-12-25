#!/usr/bin/env bash
# Runs a parked section locally.
#
#   npm run dev:observatory   the Lancashire Business Observatory
#   npm run dev:doge          the Burnley spending explorer
#   npm run dev:interactives  the seven archived games and prototypes
#
# Parked sections live under a `_`-prefixed directory so Astro's underscore rule
# keeps them out of the routed tree (see docs/parked-sections.md). Astro applies
# that rule in dev too, so viewing one means restoring the routed directory name
# for the session and putting it back afterwards.
#
# The dev server runs as a background child so Ctrl-C reaches this script's trap
# immediately rather than being swallowed while bash waits on a foreground child.
# Even if cleanup is somehow missed, the prebuild guard stops the next build.
set -euo pipefail
cd "$(dirname "$0")/.."

case "${1:-}" in
  observatory)  NAMES="lancs"; PATHS="/lancs/business/" ;;
  doge)         NAMES="doge";  PATHS="/doge/" ;;
  interactives) NAMES="lcc-budget-game burnley-budget-game lancashire-voice young-lancashire-voice budget-council the-padiham-job"
                PATHS="/lcc-budget-game/ /burnley-budget-game/ /lancashire-voice/ /young-lancashire-voice/ /budget-council/ /budget-council/burnley/ /the-padiham-job/" ;;
  *) echo "usage: $0 observatory|doge|interactives" >&2; exit 2 ;;
esac

for NAME in $NAMES; do
  if [ -d "src/pages/$NAME" ]; then
    echo "error: src/pages/$NAME already exists, so a previous run may not have cleaned up." >&2
    echo "Check 'git status', then: git mv src/pages/$NAME src/pages/_$NAME" >&2
    exit 1
  fi
  if [ ! -d "src/pages/_$NAME" ]; then
    echo "error: src/pages/_$NAME not found. Nothing to un-park." >&2
    exit 1
  fi
done

DEV_PID=""
cleanup() {
  trap - EXIT INT TERM
  if [ -n "$DEV_PID" ] && kill -0 "$DEV_PID" 2>/dev/null; then
    kill "$DEV_PID" 2>/dev/null || true
    wait "$DEV_PID" 2>/dev/null || true
  fi
  for NAME in $NAMES; do
    if [ -d "src/pages/$NAME" ]; then
      mv "src/pages/$NAME" "src/pages/_$NAME"
      echo "Re-parked src/pages/_$NAME, so it is safe to build and deploy."
    fi
  done
}
trap cleanup EXIT INT TERM

for NAME in $NAMES; do mv "src/pages/_$NAME" "src/pages/$NAME"; done
echo "Un-parked for this session only:"
for P in $PATHS; do echo "  http://localhost:4321$P"; done
echo "It is NOT published. Ctrl-C to stop and re-park."
echo ""

npm run dev &
DEV_PID=$!
wait "$DEV_PID"
