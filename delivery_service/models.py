from pydantic import BaseModel
from datetime import datetime
from enum import Enum

class DeliveryStatus(str, Enum):
    ASSIGNED = "assigned"
    PICKED_UP = "picked_up"
    IN_TRANSIT = "in_transit"
    DELIVERED = "delivered"

class Location(BaseModel):
    latitude: float
    longitude: float

class DeliveryUpdate(BaseModel):
    order_id: str
    delivery_partner_id: str
    delivery_partner_name: str
    delivery_partner_phone: str
    status: DeliveryStatus
    current_location: Location
    estimated_delivery_time: int  # in minutes
    timestamp: str = datetime.utcnow().isoformat()
