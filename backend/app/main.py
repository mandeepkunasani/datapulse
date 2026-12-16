import asyncio
import logging
import threading
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from .api import auth, data, monitoring, pipelines, sources
from .config import get_settings
from .db import Base, SessionLocal, engine
from .infra import client_key, rate_limit

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("datapulse")
settings = get_settings()


def _background_seed():
    from .services.seed import run_seed

    db = SessionLocal()
    try:
        run_seed(db)
    except Exception:
        log.exception("seeding failed")
    finally:
        db.close()


def _resume_streams():
    from sqlalchemy import select

    from .models import Pipeline
    import os

    from .services.streaming import producer, streams

    if os.getenv("DEMO_STREAMS_AUTOSTART", "true").lower() == "true":
        for kind, rate in (("sales", 4), ("web", 8), ("iot", 6)):
            producer.start(kind, rate)
    db = SessionLocal()
    try:
        for p in db.scalars(select(Pipeline).where(Pipeline.mode == "streaming", Pipeline.active.is_(True))):
            streams.start(p.id)  # resumes from the saved checkpoint
    finally:
        db.close()


@asynccontextmanager
async def lifespan(app: FastAPI):
    if engine.dialect.name == "sqlite":
        Base.metadata.create_all(engine)
    from .services.pipelines import scheduler
    from .services.streaming import streams

    if settings.seed_on_startup:
        threading.Thread(target=_background_seed, daemon=True, name="seed").start()  # API serves while seeding (the REST demo source calls back into it)
    else:
        _resume_streams()
    scheduler.start()
    yield
    streams.stop_all()


app = FastAPI(title="DataPulse API", version="1.0.0", lifespan=lifespan, docs_url="/api/docs", openapi_url="/api/openapi.json",
              description="Real-time data engineering, streaming ETL and analytics platform. Demo data is synthetic.")
app.add_middleware(CORSMiddleware, allow_origins=[o.strip() for o in settings.cors_origins.split(",")], allow_credentials=True, allow_methods=["*"], allow_headers=["*"])


@app.middleware("http")
async def limits(request: Request, call_next):
    p = request.url.path
    if p.startswith("/api") and not p.startswith(("/api/internal", "/api/demo", "/api/health")):
        try:
            rate_limit(f"global:{client_key(request)}", settings.rate_limit_per_minute)
        except Exception as e:
            return JSONResponse({"detail": getattr(e, "detail", "Rate limit exceeded")}, status_code=429)
    resp = await call_next(request)
    resp.headers["X-Content-Type-Options"] = "nosniff"
    resp.headers["X-Frame-Options"] = "DENY"
    return resp


@app.exception_handler(Exception)
async def unhandled(request: Request, exc: Exception):
    log.exception("unhandled error on %s", request.url.path)
    return JSONResponse({"detail": "Internal server error"}, status_code=500)


for r in (auth.router, sources.router, pipelines.router, data.router, monitoring.router, monitoring.internal):
    app.include_router(r, prefix="/api")


@app.get("/api/health", tags=["system"])
def health():
    return {"status": "ok", "service": "datapulse-api"}


@app.get("/metrics", include_in_schema=False)
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)
