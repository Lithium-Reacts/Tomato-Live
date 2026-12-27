from pydantic import BaseModel, ConfigDict, EmailStr, Field

from app.db.models import UserRole


# --- 1. Base Strict Model ---
class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)


# --- 2. Auth Request & Response Schemas ---
class RegisterRequest(StrictModel):
    email: EmailStr
    name: str = Field(min_length=2, max_length=120)
    password: str = Field(min_length=6, max_length=128)
    role: UserRole
    capacity: int = Field(default=2, ge=1, le=10)
    lat: float | None = Field(default=None, ge=-90.0, le=90.0)
    lng: float | None = Field(default=None, ge=-180.0, le=180.0)


class LoginRequest(StrictModel):
    email: EmailStr
    password: str = Field(min_length=1, max_length=128)


class UserResponse(BaseModel):
    id: str
    email: EmailStr
    name: str
    role: UserRole
    capacity: int
    lat: float | None = None
    lng: float | None = None


class AuthResponse(BaseModel):
    access_token: str
    token_type: str = "bearer"
    user: UserResponse


# --- 3. Eval Actors Test Hook Schemas (Exact Contract) ---
class LatLng(StrictModel):
    lat: float = Field(ge=-90.0, le=90.0)
    lng: float = Field(ge=-180.0, le=180.0)


class EvalActorsRequest(StrictModel):
    riders: int = Field(default=1, ge=0, le=500)
    restaurants: int = Field(default=1, ge=0, le=200)
    customers: int = Field(default=1, ge=0, le=500)
    near: LatLng = Field(default_factory=lambda: LatLng(lat=28.6139, lng=77.2090))
    rider_capacity: int = Field(default=2, ge=1, le=20)


class EvalRiderOut(BaseModel):
    id: str
    token: str
    capacity: int


class EvalActorOut(BaseModel):
    id: str
    token: str


class EvalActorsResponse(BaseModel):
    riders: list[EvalRiderOut]
    restaurants: list[EvalActorOut]
    customers: list[EvalActorOut]
