from datetime import datetime
from pydantic import BaseModel


# --- 1. Coordinates ---
class Coordinates(BaseModel):
    lat: float
    lng: float


# --- 2. Unified Live Tracking SSE Event ---
class TrackingEvent(BaseModel):
    type: str  # "snapshot" | "status_update" | "rider_assigned" | "location_update" | "payment_updated"
    order_id: str
    status: str
    payment_status: str | None = None
    rider_id: str | None = None
    rider_online: bool = False
    rider_location: Coordinates | None = None
    restaurant_location: Coordinates | None = None
    delivery_location: Coordinates | None = None
    distance_km: float | None = None
    eta_seconds: int | None = None
    timestamp: datetime
