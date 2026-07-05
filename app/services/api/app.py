import asyncio
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.api import router
from app.services.outbox import run_outbox_publisher
from app.topology import declare_rabbit_topology


@asynccontextmanager
async def lifespan(app: FastAPI):
    await declare_rabbit_topology()
    stop_event = asyncio.Event()
    publisher_task = asyncio.create_task(run_outbox_publisher(stop_event))
    try:
        yield
    finally:
        stop_event.set()
        await publisher_task


app = FastAPI(title="Payment Processing Service", version="0.1.0", lifespan=lifespan)
app.include_router(router)


@app.get("/health", tags=["health"])
async def health() -> dict[str, str]:
    return {"status": "ok"}
