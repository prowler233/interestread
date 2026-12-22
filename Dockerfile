ARG NODE_IMAGE=node:24-bookworm-slim
ARG PYTHON_IMAGE=python:3.12-slim-bookworm
ARG UV_IMAGE=ghcr.io/astral-sh/uv:0.9
FROM ${NODE_IMAGE} AS frontend
WORKDIR /build
COPY frontend/package.json frontend/package-lock.json ./
RUN npm ci
COPY frontend/ ./
RUN npm run build

FROM ${NODE_IMAGE} AS opencli
RUN npm install --global @jackwener/opencli@2.0.3

FROM ${UV_IMAGE} AS uv
FROM ${PYTHON_IMAGE} AS app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 UV_PYTHON_DOWNLOADS=never PATH="/app/.venv/bin:/usr/local/bin:$PATH"
WORKDIR /app
COPY --from=uv /uv /usr/local/bin/uv
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project
COPY --from=opencli /usr/local/bin/node /usr/local/bin/node
COPY --from=opencli /usr/local/lib/node_modules /usr/local/lib/node_modules
RUN ln -s /usr/local/lib/node_modules/@jackwener/opencli/dist/src/main.js /usr/local/bin/opencli \
    && useradd --create-home --uid 1000 app \
    && mkdir -p /app/.state /data/secrets /home/app/.config/interestread /home/app/.opencli \
    && chown -R app:app /app /data/secrets /home/app
COPY --chown=app:app src/ src/
COPY --chown=app:app config/ config/
COPY --chown=app:app migrations/ migrations/
COPY --chown=app:app alembic.ini ./
COPY --chown=app:app docker/ docker/
COPY --from=frontend --chown=app:app /build/dist/ frontend/dist/
USER app
EXPOSE 8000
ENTRYPOINT ["python", "-m", "src.runtime.container"]
CMD ["uvicorn", "src.api.app:app", "--host", "0.0.0.0", "--port", "8000", "--no-proxy-headers"]
