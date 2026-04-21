# ---------------------------------------------------------------------------
# Producer microservice
# Build context must be the repo ROOT, not this directory:
#   docker build -f producer/Dockerfile .
#
# This lets us COPY the shared/ module that lives outside producer/.
# ---------------------------------------------------------------------------

FROM python:3.11-slim AS base

# Keeps Python output unbuffered so logs reach Docker's collector immediately.
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app

# ---------------------------------------------------------------------------
# Install Python dependencies first — this layer is cached as long as
# requirements.txt is unchanged, even when source code is edited.
# ---------------------------------------------------------------------------
COPY producer/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

# ---------------------------------------------------------------------------
# Copy source.  Two separate COPY instructions so that changes to src/
# don't invalidate the heavier requirements layer above.
# ---------------------------------------------------------------------------
COPY shared/ ./shared/
COPY producer/src/ ./src/

# ---------------------------------------------------------------------------
# Runtime — SIGTERM triggers the graceful shutdown handler in main.py.
# Using exec form so PID 1 receives signals directly (no shell wrapper).
# ---------------------------------------------------------------------------
CMD ["python", "-m", "src.main"]
