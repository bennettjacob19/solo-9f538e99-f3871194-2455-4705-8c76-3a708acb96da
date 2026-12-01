#!/bin/sh
set -eu

# One worker: the drill session lives in process memory and the UI drives a
# single session, so state must not be spread across processes.  Threads keep
# the UI responsive while fragments are posted one at a time.
exec gunicorn \
  --bind "0.0.0.0:${PORT:-8000}" \
  --workers "${GUNICORN_WORKERS:-1}" \
  --threads "${GUNICORN_THREADS:-8}" \
  --timeout 60 \
  --access-logfile - \
  "mptcp_drill.app:create_app()"
