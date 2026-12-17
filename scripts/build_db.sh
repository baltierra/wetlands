#!/usr/bin/env bash
# Build data/wetlands.duckdb from the exported workbooks.
#   scripts/build_db.sh /path/to/wetlands-dw /path/to/reference
# The first folder holds the YYYYMMDD_YYYYMMDD export folders; the second the reference CSVs
# (see scripts/reference_from_idot_report.py). Needs: pip install -r loader/requirements.txt
set -euo pipefail
SRC="${1:?folder with the YYYYMMDD_YYYYMMDD export folders}"
REF="${2:-}"
cd "$(dirname "$0")/.."
WORK="${WORK:-work}"
python -m loader.extract --source "$SRC" --work "$WORK"
python -m loader.build --work "$WORK" ${REF:+--reference "$REF"} --out data/wetlands.duckdb "${@:3}"
