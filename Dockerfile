FROM node:24-slim AS frontend-builder
ARG APP_VERSION=dev
ENV VITE_APP_VERSION=$APP_VERSION
WORKDIR /build

RUN corepack enable
COPY frontend/package.json frontend/pnpm-lock.yaml frontend/pnpm-workspace.yaml ./
RUN pnpm install --frozen-lockfile
COPY frontend ./
COPY claude-plugin/skills/icegraph/SKILL.md /claude-plugin/skills/icegraph/SKILL.md
RUN pnpm run build

FROM python:3.12-slim AS builder
COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /bin/

WORKDIR /app
COPY backend/pyproject.toml backend/uv.lock ./

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev --no-install-project

FROM python:3.12-slim
WORKDIR /app

COPY --from=builder /app/.venv /app/.venv
ENV PATH="/app/.venv/bin:$PATH"
ENV HOME=/home/icegraph
RUN useradd --uid 10001 --user-group --create-home icegraph && chmod 755 /home/icegraph
USER 10001:10001
RUN python -c "import duckdb; connection = duckdb.connect(); connection.install_extension('quack'); connection.install_extension('httpfs')"

COPY backend ./backend
COPY images ./images
COPY LICENSE NOTICE ./

ENV PRODUCTION_MODE=true

EXPOSE 5050

COPY --from=frontend-builder /dist ./backend/static

# Python as PID 1 ignores SIGTERM. SIGINT runs the graceful shutdown.
STOPSIGNAL SIGINT

CMD ["python", "backend/main.py"]
