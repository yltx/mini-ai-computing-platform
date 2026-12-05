#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BACKEND_DIR="${REPO_ROOT}/backend"
FRONTEND_DIR="${REPO_ROOT}/frontend"

echo "[1/3] Building frontend static bundle..."
cd "${FRONTEND_DIR}"
if [ ! -d "node_modules" ]; then
  npm install
fi
npm run build

echo "[2/3] Preparing Python virtual environment..."
cd "${BACKEND_DIR}"
if [ ! -x ".venv/bin/python" ]; then
  python3 -m venv .venv
  .venv/bin/pip install -e ".[dev]"
fi

echo "[3/3] Starting Mini AI Computing Platform at http://127.0.0.1:8000 ..."
exec .venv/bin/python -m uvicorn app.main:app --host 127.0.0.1 --port 8000
