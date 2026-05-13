FROM python:3.13-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY pyproject.toml pdm.lock README.md ./

RUN pip install --no-cache-dir pdm==2.26.8

COPY src ./src

RUN pdm install --prod --no-editable

ENV PYTHONPATH=/app/src

CMD ["pdm", "run", "vol-feed"]
