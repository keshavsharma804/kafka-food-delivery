from fastapi import FastAPI, HTTPException, BackgroundTasks
from fastapi.middleware.cors import CORSMiddleware
from models import Order, OrderCreateRequest, FoodItem, OrderStatus
from producer import OrderProducer
from prometheus_fastapi_instrumentator import Instrumentator
import logging
import random
import asyncio
import uuid

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(title="Order Service", version="1.0.0")

# CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Professional Prometheus instrumentation
Instrumentator().instrument(app).expose(app)

# Initialize producer
producer = OrderProducer()

# In-memory storage
orders_db = {}

@app.on_event("startup")
async def startup_event():
    logger.info("🚀 Order Service started successfully")

@app.on_event("shutdown")
async def shutdown_event():
    producer.flush()
    logger.info("🛑 Order Service shutting down")

@app.get("/")
async def root():
    return {"service": "Order Service", "status": "running", "version": "1.0.0"}

@app.post("/api/orders", response_model=Order)
async def create_order(order_request: OrderCreateRequest):
    """Create a new food order and publish to Kafka"""
    try:
        order_id = str(uuid.uuid4())
        customer_id = f"CUST{random.randint(1000, 9999)}"
        restaurant_id = f"REST{random.randint(100, 999)}"
        
        total_amount = sum(item.price * item.quantity for item in order_request.items)
        
        order = Order(
            order_id=order_id,
            customer_id=customer_id,
            customer_name=order_request.customer_name,
            customer_phone=order_request.customer_phone,
            customer_address=order_request.customer_address,
            restaurant_id=restaurant_id,
            restaurant_name=order_request.restaurant_name,
            items=order_request.items,
            total_amount=total_amount,
            status=OrderStatus.PLACED
        )
        
        orders_db[order_id] = order
        success = producer.send_order(order.dict())
        
        if not success:
            raise HTTPException(status_code=500, detail="Failed to publish order to Kafka")
        
        logger.info(f"🛍️ New order created: {order_id} | Customer: {order_request.customer_name} | Restaurant: {order_request.restaurant_name} | Amount: ${total_amount:.2f}")
        
        return order
        
    except Exception as e:
        logger.error(f"❌ Error creating order: {str(e)}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/api/orders/{order_id}", response_model=Order)
async def get_order(order_id: str):
    """Get order details by ID"""
    if order_id not in orders_db:
        raise HTTPException(status_code=404, detail="Order not found")
    return orders_db[order_id]

@app.get("/api/orders")
async def list_orders():
    """List all orders"""
    return {"orders": list(orders_db.values()), "total": len(orders_db)}

@app.post("/api/orders/simulate")
async def simulate_orders(count: int = 5):
    """Generate random orders for testing"""
    restaurants = [
        "Pizza Palace", "Burger King", "Sushi World", "Taco Bell", 
        "Pasta House", "Chinese Garden", "Indian Spice", "Thai Kitchen"
    ]
    
    food_items_pool = [
        FoodItem(name="Margherita Pizza", quantity=1, price=12.99),
        FoodItem(name="Cheeseburger", quantity=2, price=8.99),
        FoodItem(name="California Roll", quantity=3, price=15.99),
        FoodItem(name="Chicken Tikka", quantity=1, price=14.99),
        FoodItem(name="Pad Thai", quantity=2, price=11.99),
        FoodItem(name="Caesar Salad", quantity=1, price=7.99),
    ]
    
    created_orders = []
    
    for i in range(count):
        order_request = OrderCreateRequest(
            customer_name=f"Customer {random.randint(1, 100)}",
            customer_phone=f"+1-555-{random.randint(1000, 9999)}",
            customer_address=f"{random.randint(100, 999)} Main St, City",
            restaurant_name=random.choice(restaurants),
            items=random.sample(food_items_pool, random.randint(1, 3))
        )
        
        order = await create_order(order_request)
        created_orders.append(order)
        await asyncio.sleep(0.5)
    
    return {"message": f"{count} orders created successfully", "orders": created_orders}

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
