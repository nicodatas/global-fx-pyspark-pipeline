FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    UV_SYSTEM_PYTHON=1 \
    JAVA_HOME=/usr/lib/jvm/default-java

RUN apt-get update && \
    apt-get install -y --no-install-recommends default-jre-headless procps && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app

RUN pip install --no-cache-dir uv

COPY pyproject.toml README.md ./
COPY src ./src
COPY sql ./sql

RUN uv pip install --no-cache .

CMD ["python", "-m", "fx_pipeline.pipeline", "--start-date", "2015-01-01", "--load-postgres"]
