# ---------------------------------------------------------------------------
# Consumer / ML inference microservice
# Build context must be the repo ROOT:
#   docker build -f consumer/Dockerfile .
# ---------------------------------------------------------------------------

FROM python:3.11-slim AS base

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app

# scikit-learn and numpy have large pre-built wheels — install first so this
# heavy layer is cached independently of source code changes.
COPY consumer/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY shared/ ./shared/
COPY consumer/src/ ./src/

CMD ["python", "-m", "src.main"]
