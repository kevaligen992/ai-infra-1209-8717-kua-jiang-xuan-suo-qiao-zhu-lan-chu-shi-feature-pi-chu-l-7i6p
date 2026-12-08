FROM python:3.11-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src \
    BRIDGE_CONFIG_DIR=/app/configs \
    BRIDGE_SAMPLE_DIR=/app/sample_data \
    BRIDGE_DB_PATH=/app/data/bridge_dehum_contracts.sqlite

COPY pyproject.toml requirements.txt ./
COPY src ./src
COPY configs ./configs
COPY sample_data ./sample_data
COPY tests ./tests

RUN mkdir -p /app/data

EXPOSE 8000

CMD ["python3", "-m", "bridge_dehum_feats.server", "--host", "0.0.0.0", "--port", "8000"]
