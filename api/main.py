from fastapi import FastAPI

from api.routes.health import router as health_router
from api.routes.datasets import router as datasets_router
from api.routes.metrics import router as metrics_router
from api.routes import jobs


app = FastAPI(title="ChemoStream", version="0.1.0")

app.include_router(health_router)
app.include_router(metrics_router)
app.include_router(datasets_router)
app.include_router(jobs.router)              