from fastapi import FastAPI
import asyncio
import logging

from job_pusher import worker_loop

logger = logging.getLogger("main")
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)

app = FastAPI(title="Job Pusher")


@app.on_event("startup")
async def startup_event():
    logger.info("Startup: iniciando background worker_loop()")
    # Inicia o worker em background e guarda a task no estado do app
    if getattr(app.state, "worker_task", None) is None:
        app.state.worker_task = asyncio.create_task(worker_loop())


@app.on_event("shutdown")
async def shutdown_event():
    logger.info("Shutdown: cancelando background worker_loop()")
    task = getattr(app.state, "worker_task", None)
    if task:
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            logger.info("Background task cancelado com sucesso")


@app.get("/")
async def read_root():
    return {"status": "ok"}