from pydantic import BaseModel
from datetime import datetime

class Notification(BaseModel):
    notification_id: str
    order_id: str
    event_type: str
    message: str
    timestamp: str = datetime.utcnow().isoformat()
