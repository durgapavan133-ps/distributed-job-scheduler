# Durable Multi-Worker Job Scheduler

A persistent job queue demonstrating prioritized scheduling, atomic claims, worker leases, retries and failure recovery using SQLite and a REST API.

## Architecture

```mermaid
flowchart LR
    Client --> API[FastAPI]
    API --> Logic[Domain logic]
    Logic --> Data[Model or persistent storage]
```

## Features and examples

- Enqueue allowlisted sum, checksum and simulated-failure tasks.
- Start multiple worker processes using a shared local SQLite database.
- Reclaim expired leases and prevent a stale worker from committing a result.
- Retry failures with capped exponential backoff; expose job state and counts.

```bash
# In a second terminal:
python app.py worker --name worker-1
# Start another worker in a third terminal:
python app.py worker --name worker-2
# Submit a job:
curl -X POST http://localhost:8000/jobs -H "Content-Type: application/json" -d '{"kind":"sum","numbers":[1,2,3],"priority":5}'
```

Retrieve the returned job ID at `GET /jobs/{id}`. Local workers provide at-least-once execution, not exactly-once delivery; tasks should be idempotent. This is a multi-process prototype, not a multi-host production scheduler. PostgreSQL/Redis backends and authentication are possible future extensions.

## Setup

Python 3.11 or 3.12 recommended.

```bash
python -m venv .venv
# Activate the environment (Windows: .venv\Scripts\activate; macOS/Linux: source .venv/bin/activate)
pip install -r requirements.txt
uvicorn app:app --host 127.0.0.1 --port 8000
```

Open http://127.0.0.1:8000/docs for interactive API requests.

## Automated tests

```bash
python -m unittest discover -v
```

## Docker

```bash
docker build -t distributed-job-scheduler .
docker run --rm -p 127.0.0.1:8000:8000 distributed-job-scheduler
```

Local educational project; do not deploy publicly without authentication, access controls and security review. The code was AI-assisted; review, modify and understand it before representing it as your own work.
