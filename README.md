# Real-Time Streaming Anomaly Engine

A production-grade, event-driven anomaly detection system for high-velocity financial transaction streams. The system applies an online machine learning model to a continuous Kafka stream, flagging fraudulent or anomalous transactions with sub-second latency and surfacing results in a live dashboard.

Built to demonstrate the engineering patterns required in production MLOps: strict data contracts, decoupled microservices, resilient message consumption, and containerised orchestration.

---

## System Architecture

```mermaid
graph LR
    subgraph Producer["Producer Service"]
        PG["Transaction Generator\nLog-normal distribution\n2–5% injected anomalies"]
    end

    subgraph Kafka["Apache Kafka  ·  KRaft mode"]
        T1[("financial-transactions")]
        T2[("scored-transactions")]
        T3[("anomalies")]
    end

    subgraph Consumer["Consumer Service"]
        KC["Kafka Consumer\nManual offset commit"]
        IF["IsolationForest\nCold-start buffer → 500 samples\nSliding-window retrain every 500 msgs"]
        KC --> IF
    end

    subgraph Dashboard["Dashboard Service"]
        BG["Background Kafka Thread\ncollections.deque  ·  1,000-event window"]
        UI["Plotly Dash\nLive scatter plot  ·  KPI cards\n1-second dcc.Interval"]
        BG --> UI
    end

    PG -->|"JSON  ·  ~100 events/s"| T1
    T1 --> KC
    IF -->|"ScoredTransaction\n if_score + predicted_anomaly"| T2
    IF -->|"Anomaly events only\nacks=all"| T3
    T2 --> BG
```

### Data Flow

| Step | Description |
|---|---|
| **Produce** | The producer generates synthetic `FinancialTransaction` records (log-normal amounts, US geo-coordinates) and injects anomalies at a configurable rate. Each record is serialised to JSON and keyed on `user_id` for partition affinity. |
| **Ingest** | The ML consumer polls `financial-transactions` with manual offset committing. Every message is deserialised against the `FinancialTransaction` Pydantic schema before entering the ML pipeline. |
| **Score** | An `IsolationForest` model (scikit-learn) scores each transaction on two features: `amount` and `hour_of_day` (UTC). Features are standardised via `StandardScaler`. During a 500-message cold-start phase the model accumulates training data; inference begins once the buffer is satisfied. |
| **Route** | Every scored transaction (normal and anomalous) is published to `scored-transactions` for the dashboard. Anomalies are additionally published to `anomalies` (higher durability) for downstream alerting or audit systems. |
| **Visualise** | A background thread in the dashboard service consumes `scored-transactions` into a thread-safe `deque`. A `dcc.Interval` callback reads the deque every second and rebuilds the scatter plot and KPI cards. |

---

## Key Engineering Decisions

**Kafka in KRaft mode (no Zookeeper)**
Zookeeper adds a stateful coordination cluster that must be provisioned, monitored, and scaled independently. KRaft (Kafka Raft Metadata mode, GA since Kafka 3.3) embeds consensus directly into the broker process. This reduces the infrastructure footprint from two distinct systems to one, simplifying both local development and production operations.

**Strict data contracts via Pydantic**
All inter-service message schemas (`FinancialTransaction`, `ScoredTransaction`) are defined once in `shared/schemas.py` and imported by both producer and consumer. Pydantic validates every inbound message at the boundary; a malformed payload is logged and skipped without crashing the poll loop. Schema changes are caught at import time across all services rather than at runtime in production.

**Manual Kafka offset committing**
The consumer sets `enable.auto.commit=False` and commits each offset only after the message has been fully processed (scored, routed, and persisted to the output topics). This guarantees at-least-once delivery semantics: if the process crashes mid-message, Kafka redelivers from the last committed offset. Auto-commit would silently advance the offset before processing completes, creating a data-loss window.

**Decoupled ML inference from the frontend**
The consumer and dashboard are separate processes connected only through Kafka. The consumer writes to `scored-transactions`; the dashboard reads from it. Neither service has any awareness of the other's internals. This means the dashboard can be restarted, redeployed, or scaled without touching the inference pipeline, and vice versa.

**Dual output topics with different durability levels**
`anomalies` is produced with `acks=all` (all in-sync replicas must acknowledge) because these records feed alerting and audit systems where loss is unacceptable. `scored-transactions` is produced with `acks=1` because the dashboard is a display consumer; a missed record on a crash is tolerable. Applying different durability guarantees per topic rather than over-engineering everything to `acks=all` is a deliberate throughput trade-off.

**Sliding-window model retraining**
Isolation Forest does not support incremental learning. Rather than accepting a static model trained once at startup (which degrades as the data distribution drifts), the detector refits on the most recent 5,000 samples every 500 messages. The old model remains active during the refit (which runs on all available CPU cores via `n_jobs=-1`), so there is no inference gap.

---

## Tech Stack

| Layer | Technology |
|---|---|
| Message broker | Apache Kafka 3.6 (KRaft mode) via `confluentinc/cp-kafka:7.6.1` |
| ML inference | scikit-learn `IsolationForest` + `StandardScaler` |
| Kafka client | `confluent-kafka` (C-backed librdkafka) |
| Data validation | Pydantic v2 + pydantic-settings |
| Dashboard | Plotly Dash 2.17 with `dcc.Interval` live updates |
| Containerisation | Docker + Docker Compose (single-command bring-up) |
| Language | Python 3.11 |

---

## Repository Structure

```
realtime-anomaly-engine/
├── docker-compose.yml          # Full stack orchestration
├── .env.example                # Configuration template
│
├── shared/
│   ├── schemas.py              # Pydantic message contracts (FinancialTransaction, ScoredTransaction)
│   └── logger.py               # Centralised stdout logging (Docker-safe)
│
├── producer/
│   └── src/
│       ├── generators/
│       │   ├── base.py         # Abstract BaseGenerator
│       │   └── financial.py    # Log-normal transaction generator with injected anomalies
│       ├── producer.py         # confluent-kafka Producer wrapper
│       ├── config.py           # pydantic-settings
│       └── main.py             # Entry point, rate-controlled hot loop
│
├── consumer/
│   └── src/
│       ├── detector/
│       │   ├── base.py         # Abstract BaseDetector
│       │   └── isolation_forest.py  # Cold-start buffer, StandardScaler, sliding-window refit
│       ├── consumer.py         # Kafka Consumer + dual-topic publisher
│       ├── config.py
│       └── main.py
│
└── dashboard/
    └── src/
        ├── app.py              # Dash app + background Kafka consumer thread
        ├── layout.py           # Dark-themed static layout
        ├── callbacks.py        # dcc.Interval → scatter plot + KPI cards
        └── config.py
```

---

## Quick Start

**Prerequisites:** Docker Desktop running, `git`, no other services on ports 9094, 8050, or 8080.

```bash
# 1. Clone
git clone <repo-url> realtime-anomaly-engine
cd realtime-anomaly-engine

# 2. Configure
cp .env.example .env
# Edit .env if you need to change ports or model parameters (defaults work out of the box)

# 3. Start the full stack
docker compose up --build -d

# 4. Verify all services are healthy
docker compose ps
```

The dashboard is available at **http://localhost:8050** once the consumer completes its 500-message cold-start warmup (~30 seconds at default throughput).

| Interface | URL | Purpose |
|---|---|---|
| Live dashboard | http://localhost:8050 | Scatter plot, KPI cards, anomaly markers |
| Kafka UI | http://localhost:8080 | Topic browser, consumer lag, message inspection |

```bash
# Stream anomaly events directly from the terminal
docker exec -it anomaly-kafka \
  kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic anomalies \
  --from-beginning

# Tail all service logs
docker compose logs -f

# Tear down (add -v to also wipe Kafka data)
docker compose down
```

---

## Local Development (without Docker)

Requires Python 3.11, a running Kafka container, and the `EXTERNAL` listener on `localhost:9094`.

```bash
python3 -m venv .venv && source .venv/bin/activate

pip install -r producer/requirements.txt \
            -r consumer/requirements.txt \
            -r dashboard/requirements.txt

# Terminal 1 — Producer
KAFKA_BOOTSTRAP_SERVERS=localhost:9094 PYTHONPATH=. python -m producer.src.main

# Terminal 2 — Consumer
KAFKA_BOOTSTRAP_SERVERS=localhost:9094 PYTHONPATH=. python -m consumer.src.main

# Terminal 3 — Dashboard
KAFKA_BOOTSTRAP_SERVERS=localhost:9094 PYTHONPATH=. python -m dashboard.src.app
```

---

## Configuration Reference

All parameters are set via environment variables. Copy `.env.example` to `.env` and override as needed.

| Variable | Default | Description |
|---|---|---|
| `PRODUCER_EVENTS_PER_SECOND` | `100` | Target throughput |
| `PRODUCER_ANOMALY_RATE` | `0.05` | Fraction of events injected as anomalies |
| `MODEL_WARMUP_SAMPLES` | `500` | Cold-start buffer size before inference begins |
| `MODEL_CONTAMINATION` | `0.05` | IsolationForest expected anomaly fraction — should match `PRODUCER_ANOMALY_RATE` |
| `MODEL_N_ESTIMATORS` | `100` | Trees in the IsolationForest |
| `MODEL_RETRAIN_INTERVAL` | `500` | Messages between sliding-window refits |
| `DASHBOARD_REFRESH_INTERVAL_MS` | `1000` | UI polling frequency |
| `DASHBOARD_DEQUE_MAXLEN` | `1000` | Rolling window size displayed on the scatter plot |
| `KAFKA_NUM_PARTITIONS` | `3` | Partitions per topic (auto-created) |

---

## License

MIT
