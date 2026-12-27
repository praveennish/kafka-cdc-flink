#!/usr/bin/env bash
# Re-render every .mmd in this folder to ../<name>.png. Needs mermaid-cli (mmdc) on PATH.
set -euo pipefail
cd "$(dirname "$0")"
for f in *.mmd; do
  t=$(mktemp --suffix=.mmd); cat "$f" > "$t"
  if grep -q '^flowchart' "$f"; then cat defs.txt >> "$t"; fi
  mmdc -q -i "$t" -o "../${f%.mmd}.png" -c theme.json -s 4 -b white ${PUPPETEER_CONFIG:+-p "$PUPPETEER_CONFIG"} &
done
wait
