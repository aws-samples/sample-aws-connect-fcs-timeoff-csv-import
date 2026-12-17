#!/usr/bin/env bash
# Run cfn-lint from the project virtual environment when there is one, else from PATH.
#   python3 -m venv .venv && .venv/bin/python -m pip install cfn-lint
set -euo pipefail
LINT=cfn-lint
[ -x .venv/bin/cfn-lint ] && LINT=.venv/bin/cfn-lint
exec "$LINT" infrastructure/timeoff-csv-import.yaml
