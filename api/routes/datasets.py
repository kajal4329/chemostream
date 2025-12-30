import os
from uuid import UUID
from fastapi import APIRouter, UploadFile, File, HTTPException, Depends
from sqlalchemy.orm import Session

from api.core.config import settings
from api.schemas.dataset import DatasetCreateIn, DatasetOut, UploadOut
from db.session import SessionLocal, engine
from db.models import Dataset, RawFile
from db.session import Base
import subprocess
from datetime import datetime
from db.models import JobRun
from api.infra.kafka import publish
from db.models import JobRun
from sqlalchemy import desc
from fastapi.responses import FileResponse



router = APIRouter(prefix="/datasets", tags=["datasets"])


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


@router.on_event("startup")
def create_tables():
    # MVP: auto-create. Later: Alembic migrations.
    Base.metadata.create_all(bind=engine)
    os.makedirs(settings.storage_root, exist_ok=True)
    os.makedirs(os.path.join(settings.storage_root, "raw"), exist_ok=True)


@router.post("", response_model=DatasetOut)
def create_dataset(payload: DatasetCreateIn, db: Session = Depends(get_db)):
    ds = Dataset(name=payload.name, status="CREATED")
    db.add(ds)
    db.commit()
    db.refresh(ds)
    return ds


@router.post("/{dataset_id}/upload", response_model=UploadOut)
async def upload_dataset_file(
    dataset_id: UUID,
    file: UploadFile = File(...),
    db: Session = Depends(get_db),
):
    ds = db.get(Dataset, dataset_id)
    if not ds:
        raise HTTPException(status_code=404, detail="Dataset not found")

    raw_dir = os.path.join(settings.storage_root, "raw", str(dataset_id))
    os.makedirs(raw_dir, exist_ok=True)

    storage_path = os.path.join(raw_dir, file.filename)
    # Save file
    contents = await file.read()
    with open(storage_path, "wb") as f:
        f.write(contents)

    rf = RawFile(dataset_id=dataset_id, filename=file.filename, storage_path=storage_path)
    db.add(rf)

    ds.status = "UPLOADED"
    db.add(ds)

    db.commit()

    return UploadOut(
        accepted=True,
        dataset_id=dataset_id,
        filename=file.filename,
        storage_path=storage_path,
    )


@router.post("/{dataset_id}/normalize")
def normalize_dataset(dataset_id: UUID, db: Session = Depends(get_db)):
    ds = db.get(Dataset, dataset_id)
    if not ds:
        raise HTTPException(status_code=404, detail="Dataset not found")

    raw = (
        db.query(RawFile)
        .filter(RawFile.dataset_id == dataset_id)
        .order_by(RawFile.created_at.desc())
        .first()
    )
    if not raw:
        raise HTTPException(status_code=400, detail="No raw file uploaded for this dataset")

    # 1) If a job is already queued/running, return it (idempotency)
    existing = (
        db.query(JobRun)
        .filter(
            JobRun.dataset_id == dataset_id,
            JobRun.job_type == "NORMALIZE",
            JobRun.status.in_(["QUEUED", "RUNNING"]),
        )
        .order_by(JobRun.started_at.desc())
        .first()
    )
    if existing:
        return {"job_id": str(existing.id), "dataset_id": str(dataset_id), "status": existing.status}

    # 2) If already normalized and output exists, return last success job
    out_dir = os.path.join(settings.storage_root, "normalized", str(dataset_id))
    normalized_jsonl = os.path.join(out_dir, "normalized.jsonl")
    if ds.status == "NORMALIZED" and os.path.exists(normalized_jsonl):
        latest_success = (
            db.query(JobRun)
            .filter(
                JobRun.dataset_id == dataset_id,
                JobRun.job_type == "NORMALIZE",
                JobRun.status == "SUCCESS",
            )
            .order_by(JobRun.started_at.desc())
            .first()
        )
        return {
            "job_id": str(latest_success.id) if latest_success else None,
            "dataset_id": str(dataset_id),
            "status": "SUCCESS",
            "message": "already_normalized",
        }

    # Create a new job
    job = JobRun(dataset_id=dataset_id, job_type="NORMALIZE", status="QUEUED", attempt=1)
    db.add(job)

    # Optional but useful: dataset reflects pipeline state immediately
    ds.status = "QUEUED_NORMALIZE"
    db.add(ds)

    db.commit()
    db.refresh(job)

    publish(
        topic=settings.jobs_topic,
        key=str(dataset_id),
        value={
            "job_id": str(job.id),
            "dataset_id": str(dataset_id),
            "job_type": "NORMALIZE",
            "raw_path": raw.storage_path,
        },
    )

    return {"job_id": str(job.id), "dataset_id": str(dataset_id), "status": "QUEUED"}



@router.get("/{dataset_id}")
def get_dataset(dataset_id: UUID, db: Session = Depends(get_db)):
    ds = db.get(Dataset, dataset_id)
    if not ds:
        raise HTTPException(status_code=404, detail="Dataset not found")

    raw = (
        db.query(RawFile)
        .filter(RawFile.dataset_id == dataset_id)
        .order_by(RawFile.created_at.desc())
        .first()
    )

    latest_job = (
        db.query(JobRun)
        .filter(JobRun.dataset_id == dataset_id)
        .order_by(JobRun.started_at.desc())
        .first()
    )

    return {
        "id": str(ds.id),
        "name": ds.name,
        "status": ds.status,
        "raw_records": ds.raw_records,
        "normalized_records": ds.normalized_records,
        "latest_raw_file": {
            "filename": raw.filename,
            "storage_path": raw.storage_path,
            "created_at": raw.created_at.isoformat(),
        } if raw else None,
        "latest_job": {
            "id": str(latest_job.id),
            "job_type": latest_job.job_type,
            "status": latest_job.status,
            "attempt": latest_job.attempt,
            "started_at": latest_job.started_at.isoformat() if latest_job.started_at else None,
            "finished_at": latest_job.finished_at.isoformat() if latest_job.finished_at else None,
            "message": latest_job.message,
        } if latest_job else None,
    }


@router.get("/{dataset_id}/normalized")
def download_normalized(dataset_id: UUID):
    path = os.path.join(settings.storage_root, "normalized", str(dataset_id), "normalized.jsonl")
    if not os.path.exists(path):
        raise HTTPException(status_code=404, detail="normalized.jsonl not found")
    return FileResponse(path, media_type="application/json", filename="normalized.jsonl")


@router.get("/{dataset_id}/normalize/summary")
def normalize_summary(dataset_id: UUID):
    path = os.path.join(settings.storage_root, "normalized", str(dataset_id), "normalize_summary.json")
    if not os.path.exists(path):
        raise HTTPException(status_code=404, detail="normalize_summary.json not found")
    return FileResponse(path, media_type="application/json", filename="normalize_summary.json")


jobs_router = APIRouter(prefix="/jobs", tags=["jobs"])

@jobs_router.get("/{job_id}")
def get_job(job_id: UUID, db: Session = Depends(get_db)):
    job = db.get(JobRun, job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    return {
        "id": str(job.id),
        "dataset_id": str(job.dataset_id),
        "job_type": job.job_type,
        "status": job.status,
        "attempt": job.attempt,
        "started_at": job.started_at.isoformat() if job.started_at else None,
        "finished_at": job.finished_at.isoformat() if job.finished_at else None,
        "message": job.message,
    }


@router.get("/{dataset_id}")
def get_dataset(dataset_id: UUID, db: Session = Depends(get_db)):
    ds = db.get(Dataset, dataset_id)
    if not ds:
        raise HTTPException(status_code=404, detail="Dataset not found")

    raw = (
        db.query(RawFile)
        .filter(RawFile.dataset_id == dataset_id)
        .order_by(RawFile.created_at.desc())
        .first()
    )

    latest_job = (
        db.query(JobRun)
        .filter(JobRun.dataset_id == dataset_id)
        .order_by(JobRun.started_at.desc())
        .first()
    )

    return {
        "id": str(ds.id),
        "name": ds.name,
        "status": ds.status,
        "raw_records": ds.raw_records,
        "normalized_records": ds.normalized_records,
        "latest_raw_file": {
            "filename": raw.filename,
            "storage_path": raw.storage_path,
            "created_at": raw.created_at.isoformat(),
        } if raw else None,
        "latest_job": {
            "id": str(latest_job.id),
            "job_type": latest_job.job_type,
            "status": latest_job.status,
            "attempt": latest_job.attempt,
            "started_at": latest_job.started_at.isoformat() if latest_job.started_at else None,
            "finished_at": latest_job.finished_at.isoformat() if latest_job.finished_at else None,
            "message": latest_job.message,
        } if latest_job else None,
    }


@router.get("/{dataset_id}/normalized")
def download_normalized(dataset_id: UUID):
    path = os.path.join(settings.storage_root, "normalized", str(dataset_id), "normalized.jsonl")
    if not os.path.exists(path):
        raise HTTPException(status_code=404, detail="normalized.jsonl not found")
    return FileResponse(path, media_type="application/json", filename="normalized.jsonl")


@router.get("/{dataset_id}/normalize/summary")
def normalize_summary(dataset_id: UUID):
    path = os.path.join(settings.storage_root, "normalized", str(dataset_id), "normalize_summary.json")
    if not os.path.exists(path):
        raise HTTPException(status_code=404, detail="normalize_summary.json not found")
    return FileResponse(path, media_type="application/json", filename="normalize_summary.json")

