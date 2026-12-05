# Stage 1: Build Frontend Static Bundle
FROM node:22-alpine AS web-builder
WORKDIR /build/frontend
COPY frontend/package.json frontend/package-lock.json ./
RUN npm ci
COPY frontend/ ./
RUN npm run build

# Stage 2: Python FastAPI Control Plane + Static Assets
FROM python:3.12-slim
WORKDIR /app

COPY backend/pyproject.toml backend/requirements.txt ./backend/
COPY backend/app ./backend/app
RUN pip install --no-cache-dir ./backend

COPY --from=web-builder /build/frontend/dist ./frontend/dist

ENV AICP_DB_PATH=/data/platform.db
ENV PYTHONUNBUFFERED=1
VOLUME ["/data"]
EXPOSE 8000

CMD ["uvicorn", "app.main:app", "--app-dir", "/app/backend", "--host", "0.0.0.0", "--port", "8000"]
