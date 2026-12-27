from datetime import datetime
from pydantic import BaseModel, ConfigDict, Field


# --- 1. Location Ping Schemas ---
class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)


class RiderLocationPingRequest(StrictModel):
    lat: float = Field(ge=-90.0, le=90.0)
    lng: float = Field(ge=-180.0, le=180.0)


class RiderLocationPingResponse(BaseModel):
    rider_id: str
    lat: float
    lng: float
    online_ttl_seconds: int
    recorded_at: datetime


# --- 2. Rider Offers Test Hook Contract ---
class RiderOfferItem(BaseModel):
    offer_id: str
    order_id: str


class RiderOffersResponse(BaseModel):
    offers: list[RiderOfferItem]


# --- 3. Accept Offer Response ---
class AcceptOfferResponse(BaseModel):
    offer_id: str
    order_id: str
    rider_id: str
    status: str
    accepted_at: datetime
