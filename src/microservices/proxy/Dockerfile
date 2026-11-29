FROM ghcr.io/astral-sh/uv:python3.13-trixie-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    UV_PROJECT_ENVIRONMENT=/workspace/venv \
    PATH="/workspace/venv/bin:$PATH"

WORKDIR /workspace

RUN groupadd -g 1001 app && \
    useradd -u 1001 -g 1001 app && \
    chown -R 1001:1001 /workspace

USER 1001

COPY --chown=1001:1001 pyproject.toml uv.lock ./
RUN uv sync --locked --no-default-groups --no-cache --no-editable

COPY --chown=1001:1001 app ./app

EXPOSE 8000
CMD ["sh", "-c", "exec uvicorn app.main:app --host 0.0.0.0 --port \"${PORT:-8000}\" --http h11 --ws none --no-access-log --no-server-header --no-date-header"]
