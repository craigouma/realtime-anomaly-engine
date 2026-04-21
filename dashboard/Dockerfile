# ---------------------------------------------------------------------------
# Dashboard microservice
# Build context must be the repo ROOT:
#   docker build -f dashboard/Dockerfile .
# ---------------------------------------------------------------------------

FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app

COPY dashboard/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY shared/ ./shared/
COPY dashboard/src/ ./src/

# Dash's built-in server is fine for dev/demo.
# For production swap to: gunicorn --workers 1 --threads 4 "src.app:server"
CMD ["python", "-m", "src.app"]
