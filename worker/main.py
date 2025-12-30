import json
import os
import subprocess
from datetime import datetime
from uuid import UUID

from confluent_kafka import Consumer
from sqlalchemy.orm import Session

from api.core.config import settings
from db.session import SessionLocal
from db.models import Dataset, JobRun

MAX_ATTEMPTS = 3

def main():
    c = Consumer({
        "bootstrap.servers": settings.kafka_brokers,
        "group.id": "chemostream-worker",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    c.subscribe([settings.jobs_topic])

    while True:
        msg = c.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            # Don't silently ignore forever
            continue

        payload = json.loads(msg.value().decode("utf-8"))
        job_id = UUID(payload["job_id"])
        dataset_id = UUID(payload["dataset_id"])
        raw_path = payload["raw_path"]
        job_type = payload["job_type"]

        db: Session = SessionLocal()
        try:
            job: JobRun | None = db.get(JobRun, job_id)
            ds: Dataset | None = db.get(Dataset, dataset_id)

            if not job or not ds:
                c.commit(msg)
                continue

            # Skip if already succeeded (duplicate delivery)
            if job.status == "SUCCESS":
                c.commit(msg)
                continue

            # Mark running + bump attempt if it was previously failed
            if job.status in ["FAILED", "DEAD"]:
                # already handled; commit to avoid loops
                c.commit(msg)
                continue

            job.status = "RUNNING"
            db.commit()

            if job_type != "NORMALIZE":
                raise RuntimeError(f"Unsupported job_type={job_type}")

            out_dir = os.path.join(settings.storage_root, "normalized", str(dataset_id))
            os.makedirs(out_dir, exist_ok=True)

            subprocess.run([
                "/opt/spark/bin/spark-submit",
                "/app/pipelines/spark_normalize/normalize.py",
                "--dataset-id", str(dataset_id),
                "--input", raw_path,
                "--out", out_dir,
            ], check=True)

            summary_path = os.path.join(out_dir, "normalize_summary.json")
            with open(summary_path) as f:
                summary = json.load(f)

            ds.raw_records = int(summary["raw_rows"])
            ds.normalized_records = int(summary["normalized_rows"])
            ds.status = "NORMALIZED"

            job.status = "SUCCESS"
            job.finished_at = datetime.utcnow()
            job.message = f"normalized_jsonl={summary.get('normalized_jsonl')}"
            db.commit()

            c.commit(msg)

        except Exception as e:
            # Retry policy + dead-letter
            try:
                job = db.get(JobRun, job_id)
                if job:
                    job.attempt = int(job.attempt or 1)

                    job.message = str(e)[:480]
                    job.finished_at = datetime.utcnow()

                    if job.attempt >= MAX_ATTEMPTS:
                        job.status = "DEAD"
                        db.commit()
                        # commit so this poison message doesn't loop forever
                        c.commit(msg)
                    else:
                        job.status = "FAILED"
                        job.attempt = job.attempt + 1
                        db.commit()
                        # DO NOT commit => Kafka redelivery => retry
            finally:
                pass
        finally:
            db.close()

if __name__ == "__main__":
    main()
