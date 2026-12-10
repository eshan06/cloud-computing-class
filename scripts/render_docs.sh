#!/usr/bin/env bash
# Render the D1, D2 and final documents in docs/ from HTML to PDF with headless Google Chrome (macOS path by default).
#   scripts/render_docs.sh
set -euo pipefail

CHROME="${CHROME:-/Applications/Google Chrome.app/Contents/MacOS/Google Chrome}"
cd "$(dirname "$0")/.."
profile="$(mktemp -d)"
trap 'rm -rf "$profile"' EXIT

for html in docs/d1/D1_proposal_team5.html docs/d2/D2_progress_report_team5.html docs/d2/D2_status_slides_team5.html \
            docs/final/group5-report.html docs/final/group5-slides.html; do
  pdf="${html%.html}.pdf"
  "$CHROME" --headless=new --disable-gpu --no-pdf-header-footer --user-data-dir="$profile" \
    --print-to-pdf="$PWD/$pdf" "file://$PWD/$html" >/dev/null 2>&1
  echo "$pdf"
done
