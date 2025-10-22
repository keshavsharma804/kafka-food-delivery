from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from consumer import NotificationConsumer
from prometheus_fastapi_instrumentator import Instrumentator
import logging
import threading

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(title="Notification Service", version="1.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Professional Prometheus instrumentation
Instrumentator().instrument(app).expose(app)

consumer = NotificationConsumer()

@app.on_event("startup")
async def startup_event():
    logger.info("🚀 Notification Service started")
    consumer_thread = threading.Thread(target=consumer.start_consuming, daemon=True)
    consumer_thread.start()

@app.on_event("shutdown")
async def shutdown_event():
    logger.info("🛑 Notification Service shutting down")

@app.get("/")
async def root():
    return {"service": "Notification Service", "status": "running", "version": "1.0.0"}

@app.get("/notifications")
async def get_notifications(limit: int = 50):
    """Get recent notifications"""
    return {
        "notifications": consumer.notifications[-limit:],
        "total": len(consumer.notifications)
    }

@app.get("/health")
async def health():
    return {"status": "healthy"}

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
