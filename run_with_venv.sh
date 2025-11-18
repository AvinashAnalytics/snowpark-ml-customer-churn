#!/usr/bin/env bash
# Run commands using the repository Python virtualenv (POSIX shell).
# Usage:
#   ./run_with_venv.sh -m 03_ml_model.evaluate_model
#   ./run_with_venv.sh src/03_ml_model/evaluate_model.py --model-dir ../models/...

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PY_OVERRIDE="${VENV_PYTHON:-${SNOWPARK_PYTHON}}"
if [ -n "$PY_OVERRIDE" ]; then
  PYTHON="$PY_OVERRIDE"
else
  PYTHON="$SCRIPT_DIR/00_setup/snowpark_env_311/Scripts/python.exe"
  if [ ! -x "$PYTHON" ]; then
    PYTHON="$SCRIPT_DIR/00_setup/venv/bin/python"
  fi
fi

if [ ! -x "$PYTHON" ]; then
  echo "Python executable not found at $PYTHON"
  echo "Set VENV_PYTHON or create the venv at 00_setup/snowpark_env_311"
  exit 1
fi

# Execute Python with all provided args
"$PYTHON" "$@"
exit $?
