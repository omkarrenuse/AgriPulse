"""
AgriPulse — Shared ML service authentication
Provides a FastAPI dependency that validates the X-ML-API-Key header.

Usage in each service:
    from shared.auth import require_api_key
    app = FastAPI(dependencies=[Depends(require_api_key)])

Set ML_API_KEY env var to enable auth.
If the variable is unset the check is skipped (dev mode) and a warning is logged.
"""

import os
import logging
from fastapi import Header, HTTPException, status

logger = logging.getLogger("mlauth")

_API_KEY = os.getenv("ML_API_KEY", "")

if not _API_KEY:
    logger.warning(
        "ML_API_KEY is not set — API key authentication is DISABLED. "
        "Set ML_API_KEY in production to secure this service."
    )


async def require_api_key(x_ml_api_key: str = Header(default="")) -> None:
    """
    FastAPI dependency: validates the X-ML-API-Key header.
    Skipped entirely when ML_API_KEY env var is not configured (dev mode).
    """
    if not _API_KEY:
        # Auth disabled — dev/local mode
        return
    if x_ml_api_key != _API_KEY:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or missing API key",
            headers={"WWW-Authenticate": "ApiKey"},
        )
