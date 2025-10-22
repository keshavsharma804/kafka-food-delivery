from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect
from fastapi.templating import Jinja2Templates
from fastapi.staticfiles import StaticFiles
from fastapi.middleware.cors import CORSMiddleware
from confluent_kafka import Consumer
import json
import logging
import os
import threading
import asyncio
from typing import List

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(title="Food Delivery Dashboard")

app.mount("/static", StaticFiles(directory="static"), name="static")
templates = Jinja2Templates(directory="templates")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Store recent events
recent_events = {
    'orders': [],
    'restaurant_updates': [],
    'delivery_tracking': [],
}

# WebSocket connection manager
class ConnectionManager:
    def __init__(self):
        self.active_connections: List[WebSocket] = []

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)
        logger.info(f"✅ WebSocket client connected. Total: {len(self.active_connections)}")

    def disconnect(self, websocket: WebSocket):
        self.active_connections.remove(websocket)
        logger.info(f"❌ WebSocket client disconnected. Total: {len(self.active_connections)}")

    async def broadcast(self, message: dict):
        disconnected = []
        for connection in self.active_connections:
            try:
                await connection.send_json(message)
            except Exception as e:
                logger.error(f"Error broadcasting: {e}")
                disconnected.append(connection)
        
        for conn in disconnected:
            if conn in self.active_connections:
                self.active_connections.remove(conn)

manager = ConnectionManager()

class DashboardConsumer:
    def __init__(self):
        self.bootstrap_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:29092')
        self.consumer = Consumer({
            'bootstrap.servers': self.bootstrap_servers,
            'group.id': 'dashboard-group',
            'auto.offset.reset': 'latest',
            'enable.auto.commit': True
        })
        self.consumer.subscribe(['order_events', 'restaurant_updates', 'delivery_tracking'])
        logger.info("Dashboard consumer initialized")

    def start_consuming(self):
        logger.info("Dashboard consumer started")
        try:
            while True:
                msg = self.consumer.poll(1.0)
                if msg is None:
                    continue
                if msg.error():
                    continue
                
                try:
                    topic = msg.topic()
                    data = json.loads(msg.value().decode('utf-8'))
                    
                    if topic == 'order_events':
                        recent_events['orders'].append(data)
                        recent_events['orders'] = recent_events['orders'][-20:]
                    elif topic == 'restaurant_updates':
                        recent_events['restaurant_updates'].append(data)
                        recent_events['restaurant_updates'] = recent_events['restaurant_updates'][-20:]
                    elif topic == 'delivery_tracking':
                        recent_events['delivery_tracking'].append(data)
                        recent_events['delivery_tracking'] = recent_events['delivery_tracking'][-20:]
                    
                    asyncio.run(manager.broadcast({
                        'type': 'kafka_event',
                        'topic': topic,
                        'data': data
                    }))
                    
                except Exception as e:
                    logger.error(f"Error processing message: {e}")
        except Exception as e:
            logger.error(f"Consumer error: {e}")
        finally:
            self.consumer.close()

dashboard_consumer = DashboardConsumer()

@app.on_event("startup")
async def startup_event():
    logger.info("🚀 Frontend Dashboard started")
    consumer_thread = threading.Thread(target=dashboard_consumer.start_consuming, daemon=True)
    consumer_thread.start()

@app.get("/")
async def root(request: Request):
    return templates.TemplateResponse("login.html", {"request": request})

@app.get("/login")
async def login_page(request: Request):
    return templates.TemplateResponse("login.html", {"request": request})

@app.get("/dashboard")
async def dashboard(request: Request):
    return templates.TemplateResponse("index.html", {"request": request})

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await manager.connect(websocket)
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        manager.disconnect(websocket)

@app.get("/api/events")
async def get_events():
    return recent_events

@app.get("/api/stats")
async def get_stats():
    return {
        "total_orders": len(recent_events['orders']),
        "total_restaurant_updates": len(recent_events['restaurant_updates']),
        "total_deliveries": len(recent_events['delivery_tracking']),
        "active_deliveries": len([d for d in recent_events['delivery_tracking'] if d.get('status') == 'in_transit'])
    }

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
