from pydantic import BaseModel, Field
from typing import List, Optional
from datetime import datetime
from enum import Enum
import uuid

class OrderStatus(str, Enum):
    PLACED = "placed"
    CONFIRMED = "confirmed"
    REJECTED = "rejected"
    PREPARING = "preparing"
    READY_FOR_PICKUP = "ready_for_pickup"
    PICKED_UP = "picked_up"
    IN_TRANSIT = "in_transit"
    DELIVERED = "delivered"
    CANCELLED = "cancelled"

class FoodItem(BaseModel):
    name: str
    quantity: int
    price: float

class Order(BaseModel):
    order_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    customer_id: str
    customer_name: str
    customer_phone: str
    customer_address: str
    restaurant_id: str
    restaurant_name: str
    items: List[FoodItem]
    total_amount: float
    status: OrderStatus = OrderStatus.PLACED
    timestamp: str = Field(default_factory=lambda: datetime.utcnow().isoformat())
    
class OrderCreateRequest(BaseModel):
    customer_name: str
    customer_phone: str
    customer_address: str
    restaurant_name: str
    items: List[FoodItem]
