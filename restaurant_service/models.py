from pydantic import BaseModel
from datetime import datetime
from enum import Enum

class RestaurantStatus(str, Enum):
    ACCEPTED = "accepted"
    REJECTED = "rejected"
    PREPARING = "preparing"
    READY = "ready"

class RestaurantUpdate(BaseModel):
    order_id: str
    restaurant_id: str
    restaurant_name: str
    status: RestaurantStatus
    estimated_prep_time: int  # in minutes
    rejection_reason: str = None
    timestamp: str = datetime.utcnow().isoformat()
