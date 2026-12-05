$ErrorActionPreference = "Stop"
$RepoRoot = Split-Path -Parent $PSScriptRoot
$BackendDir = Join-Path $RepoRoot "backend"
$FrontendDir = Join-Path $RepoRoot "frontend"
$VenvPython = Join-Path $BackendDir ".venv\Scripts\python.exe"

Write-Host "[1/3] Building frontend static bundle..." -ForegroundColor Cyan
Push-Location $FrontendDir
try {
    if (-not (Test-Path -LiteralPath "node_modules")) {
        npm install
    }
    npm run build
} finally {
    Pop-Location
}

Write-Host "[2/3] Preparing Python virtual environment..." -ForegroundColor Cyan
Push-Location $BackendDir
try {
    if (-not (Test-Path -LiteralPath $VenvPython)) {
        python -m venv .venv
        & $VenvPython -m pip install -e ".[dev]"
    }
    Write-Host "[3/3] Starting Mini AI Computing Platform at http://127.0.0.1:8000 ..." -ForegroundColor Green
    & $VenvPython -m uvicorn app.main:app --host 127.0.0.1 --port 8000
} finally {
    Pop-Location
}
