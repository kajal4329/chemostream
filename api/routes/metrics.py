from fastapi import APIRouter, Response
from prometheus_client import generate_latest, CONTENT_TYPE_LATEST, Counter

router = APIRouter()

requests_total = Counter("api_requests_total", "Total API requests", ["path"])


@router.get("/metrics")
def metrics():
    # Minimal: prove scraping works.
    requests_total.labels(path="/metrics").inc()
    data = generate_latest()
    return Response(content=data, media_type=CONTENT_TYPE_LATEST)
