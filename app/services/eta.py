from datetime import datetime, timezone
import math

# --- 1. ETA Constants & Haversine Formula ---
ROAD_DETOUR_FACTOR = 1.3          # Straight-line -> realistic urban road distance
DEFAULT_SPEED_KMH = 25.0          # Default urban delivery speed (~6.94 m/s)
MIN_SPEED_KMH = 10.0              # Floor for heavy traffic / slow movement
MAX_SPEED_KMH = 50.0              # Ceiling to filter GPS jitter spikes
DEFAULT_PREP_SECONDS = 600        # 10 mins baseline kitchen prep time
DISPATCH_BUFFER_SECONDS = 120     # 2 mins expected rider matching buffer
PICKUP_BUFFER_SECONDS = 90        # 1.5 mins handover buffer at restaurant


def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    r_earth = 6371.0
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    d_phi = math.radians(lat2 - lat1)
    d_lambda = math.radians(lng2 - lng1)
    a = (
        math.sin(d_phi / 2) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(d_lambda / 2) ** 2
    )
    return 2.0 * r_earth * math.atan2(math.sqrt(a), math.sqrt(1.0 - a))


# --- 2. Exponential Moving Average (EMA) Speed Smoothing ---
def update_ema_speed_kmh(
    prev_lat: float,
    prev_lng: float,
    prev_ts: float,
    new_lat: float,
    new_lng: float,
    new_ts: float,
    prev_speed_kmh: float | None = None,
    alpha: float = 0.35,
) -> float:
    """
    Computes an exponentially smoothed rider speed from consecutive GPS pings.
    Ignores stationary pings or tiny intervals to avoid noisy ETA jumps.
    """
    baseline = prev_speed_kmh or DEFAULT_SPEED_KMH
    dt_seconds = new_ts - prev_ts
    if dt_seconds < 1.0 or dt_seconds > 120.0:
        return baseline

    moved_km = haversine_km(prev_lat, prev_lng, new_lat, new_lng) * ROAD_DETOUR_FACTOR
    if moved_km < 0.005:
        return baseline

    instant_kmh = (moved_km / dt_seconds) * 3600.0
    clamped_kmh = max(MIN_SPEED_KMH, min(MAX_SPEED_KMH, instant_kmh))
    return round(alpha * clamped_kmh + (1.0 - alpha) * baseline, 2)


def _travel_seconds(distance_km: float, speed_kmh: float) -> int:
    effective_speed = max(MIN_SPEED_KMH, min(MAX_SPEED_KMH, speed_kmh))
    road_km = distance_km * ROAD_DETOUR_FACTOR
    return int((road_km / effective_speed) * 3600)


# --- 3. State-Aware Dynamic Order ETA Calculator ---
def compute_order_eta(
    order_status: str,
    restaurant_lat: float | None,
    restaurant_lng: float | None,
    delivery_lat: float,
    delivery_lng: float,
    rider_lat: float | None = None,
    rider_lng: float | None = None,
    rider_speed_kmh: float | None = None,
    placed_at: datetime | None = None,
) -> tuple[int | None, float | None]:
    """
    Returns (eta_seconds, remaining_distance_km) across all order lifecycle states.
    """
    speed = rider_speed_kmh or DEFAULT_SPEED_KMH

    if order_status == "DELIVERED":
        return 0, 0.0
    if order_status == "CANCELLED":
        return None, None

    rest_to_cust_km: float | None = None
    if restaurant_lat is not None and restaurant_lng is not None:
        rest_to_cust_km = haversine_km(
            restaurant_lat, restaurant_lng, delivery_lat, delivery_lng
        )

    if order_status == "PICKED_UP":
        if rider_lat is not None and rider_lng is not None:
            dist_km = haversine_km(rider_lat, rider_lng, delivery_lat, delivery_lng)
            if dist_km <= 0.05:
                return 15, round(dist_km, 3)
            return max(20, _travel_seconds(dist_km, speed)), round(dist_km, 3)
        if rest_to_cust_km is not None:
            return max(60, _travel_seconds(rest_to_cust_km, speed)), round(
                rest_to_cust_km, 3
            )
        return 600, None

    if order_status == "READY":
        if (
            rider_lat is not None
            and rider_lng is not None
            and restaurant_lat is not None
            and restaurant_lng is not None
            and rest_to_cust_km is not None
        ):
            to_rest_km = haversine_km(rider_lat, rider_lng, restaurant_lat, restaurant_lng)
            total_km = to_rest_km + rest_to_cust_km
            eta = (
                _travel_seconds(to_rest_km, speed)
                + PICKUP_BUFFER_SECONDS
                + _travel_seconds(rest_to_cust_km, speed)
            )
            return max(60, eta), round(total_km, 3)

        if rest_to_cust_km is not None:
            eta = (
                DISPATCH_BUFFER_SECONDS
                + PICKUP_BUFFER_SECONDS
                + _travel_seconds(rest_to_cust_km, speed)
            )
            return max(120, eta), round(rest_to_cust_km, 3)
        return 900, None

    # PLACED or ACCEPTED: remaining kitchen prep + delivery travel time
    prep_remaining = DEFAULT_PREP_SECONDS
    if placed_at is not None:
        elapsed = (datetime.now(timezone.utc) - placed_at).total_seconds()
        prep_remaining = max(120, int(DEFAULT_PREP_SECONDS - elapsed))

    travel = (
        _travel_seconds(rest_to_cust_km, DEFAULT_SPEED_KMH)
        if rest_to_cust_km is not None
        else 600
    )
    return (
        prep_remaining + PICKUP_BUFFER_SECONDS + travel,
        round(rest_to_cust_km, 3) if rest_to_cust_km is not None else None,
    )
