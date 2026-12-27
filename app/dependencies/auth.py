import uuid
from fastapi import Depends, Query, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.exceptions import AppError
from app.core.security import decode_access_token
from app.db.models import User, UserRole
from app.db.session import AsyncSessionLocal, get_db

# --- 1. HTTP Bearer Scheme ---
bearer_scheme = HTTPBearer(auto_error=False)


# --- 2. Standard JWT User Dependency ---
async def get_current_user(
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
    db: AsyncSession = Depends(get_db),
) -> User:
    if credentials is None or credentials.scheme.lower() != "bearer":
        raise AppError(
            status_code=status.HTTP_401_UNAUTHORIZED,
            code="MISSING_TOKEN",
            message="Authorization header with Bearer token is required.",
        )

    payload = decode_access_token(credentials.credentials)

    try:
        user_uuid = uuid.UUID(payload["sub"])
    except ValueError:
        raise AppError(
            status_code=status.HTTP_401_UNAUTHORIZED,
            code="INVALID_TOKEN",
            message="Token subject is not a valid user ID.",
        )

    result = await db.execute(select(User).where(User.id == user_uuid))
    user = result.scalar_one_or_none()
    if user is None:
        raise AppError(
            status_code=status.HTTP_401_UNAUTHORIZED,
            code="USER_NOT_FOUND",
            message="Authenticated user no longer exists.",
        )

    return user


# --- 3. Role-Based Access Control (RBAC) Dependency ---
def require_roles(*allowed_roles: UserRole):
    async def role_checker(current_user: User = Depends(get_current_user)) -> User:
        if current_user.role not in allowed_roles:
            allowed_str = ", ".join(r.value for r in allowed_roles)
            raise AppError(
                status_code=status.HTTP_403_FORBIDDEN,
                code="FORBIDDEN",
                message=(
                    f"Role '{current_user.role.value}' is not authorized. "
                    f"Required: [{allowed_str}]."
                ),
            )
        return current_user

    return role_checker


# --- 4. SSE Auth Dependency (Short-Lived DB Session) ---
async def get_current_user_sse(
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
    token: str | None = Query(
        default=None, description="Optional JWT for browser EventSource"
    ),
) -> User:
    raw_token: str | None = None
    if credentials is not None and credentials.scheme.lower() == "bearer":
        raw_token = credentials.credentials
    elif token:
        raw_token = token

    if not raw_token:
        raise AppError(
            status_code=status.HTTP_401_UNAUTHORIZED,
            code="MISSING_TOKEN",
            message="Provide a Bearer token in Authorization header or ?token= query param.",
        )

    payload = decode_access_token(raw_token)
    try:
        user_uuid = uuid.UUID(payload["sub"])
    except ValueError:
        raise AppError(
            status_code=status.HTTP_401_UNAUTHORIZED,
            code="INVALID_TOKEN",
            message="Token subject is not a valid user ID.",
        )

    # Releases DB connection before the long-lived SSE stream opens
    async with AsyncSessionLocal() as db:
        result = await db.execute(select(User).where(User.id == user_uuid))
        user = result.scalar_one_or_none()
        if user is None:
            raise AppError(
                status_code=status.HTTP_401_UNAUTHORIZED,
                code="USER_NOT_FOUND",
                message="Authenticated user no longer exists.",
            )
        return user
