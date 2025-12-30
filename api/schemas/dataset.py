from pydantic import BaseModel, Field
from uuid import UUID
from datetime import datetime


class DatasetCreateIn(BaseModel):
    name: str = Field(default="untitled", min_length=1, max_length=200)


class DatasetOut(BaseModel):
    id: UUID
    name: str
    status: str
    created_at: datetime

    class Config:
        from_attributes = True


class UploadOut(BaseModel):
    accepted: bool
    dataset_id: UUID
    filename: str
    storage_path: str
