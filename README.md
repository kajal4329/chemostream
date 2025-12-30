🚀 ChemoStream

ChemoStream is an end-to-end, event-driven data processing system that takes raw datasets, processes them asynchronously using Spark, and produces clean, normalized outputs — all with full job tracking, retries, and observability.

Think of it as “upload data → trigger processing → track job → download results”, built the same way real production data platforms are built.

This is not just a script.
This is a mini data platform.

🧠 What problem does ChemoStream solve?

In real systems:

Data uploads are slow and unreliable

Heavy processing (Spark, ML, validation) must not block APIs

Jobs must be queued, retried, tracked

Outputs must be stored and downloadable

Systems must be observable and debuggable

ChemoStream solves this by separating concerns:

API handles requests

Kafka handles job queuing

Worker handles heavy Spark processing

Database tracks state

Filesystem stores artifacts

Prometheus exposes metrics

🏗️ High-level architecture (simple words)
Client
  |
  |  (upload / trigger)
  v
FastAPI (API service)
  |
  |  publish job
  v
Kafka / Redpanda (job queue)
  |
  |  consume job
  v
Worker (Spark)
  |
  |  process data
  v
Storage + Database


Each component does one job well.

🧩 Components explained (no jargon)
1️⃣ API (FastAPI)

Accepts dataset creation

Accepts file uploads

Triggers background jobs

Exposes dataset & job status

Allows downloading processed results

Important:
The API never runs Spark. It only requests work.

2️⃣ Kafka (Redpanda)

Acts like a task queue

Stores jobs safely

Ensures jobs are not lost

Allows retries and scaling workers later

3️⃣ Worker (Spark-based)

Listens to Kafka

Picks up jobs

Runs Spark normalization

Writes results to disk

Updates database with success / failure

This is where heavy compute happens.

4️⃣ Database (PostgreSQL)

Tracks:

Datasets

Uploaded raw files

Job runs

Status (QUEUED, RUNNING, SUCCESS, FAILED)

Record counts and messages

This gives full visibility into the pipeline.

5️⃣ Storage

Raw files stored per dataset

Normalized outputs stored per dataset

JSONL + summary files generated

All outputs are downloadable via API.

6️⃣ Metrics (Prometheus)

Exposes system health

Can be extended to track job durations, failures, throughput

🔄 End-to-end workflow
Step 1: Create a dataset
POST /datasets


Creates a logical dataset entry.

Step 2: Upload a raw file
POST /datasets/{dataset_id}/upload


Stores the file and links it to the dataset.

Step 3: Trigger normalization
POST /datasets/{dataset_id}/normalize


What actually happens:

API creates a job record

Job is published to Kafka

Worker consumes the job

Spark processes the file

Results are written to storage

Job + dataset status updated

This is fully asynchronous.

Step 4: Check job status
GET /jobs/{job_id}


See if job is:

QUEUED

RUNNING

SUCCESS

FAILED

Step 5: Check dataset status
GET /datasets/{dataset_id}


Returns:

Dataset state

Record counts

Latest job info

Latest uploaded file

Step 6: Download results
GET /datasets/{dataset_id}/normalized
GET /datasets/{dataset_id}/normalize/summary

✅ Features implemented

✔ Asynchronous job processing
✔ Kafka-based job queue
✔ Spark data normalization
✔ Idempotent job triggering
✔ Job retry safety
✔ Persistent storage
✔ Dataset & job tracking
✔ Downloadable artifacts
✔ Prometheus metrics
✔ Dockerized setup

This is well beyond a basic MVP.

🐳 Running locally
docker compose up -d --build


Services started:

API → http://localhost:8000

Prometheus → http://localhost:9090

PostgreSQL

Redpanda (Kafka)

Worker

🧪 Example curl flow
# create dataset
curl -X POST localhost:8000/datasets -H "Content-Type: application/json" -d '{"name":"demo"}'

# upload file
curl -X POST localhost:8000/datasets/<id>/upload -F "file=@sample.csv"

# trigger normalize
curl -X POST localhost:8000/datasets/<id>/normalize

# check dataset
curl localhost:8000/datasets/<id>

# download output
curl -O localhost:8000/datasets/<id>/normalized