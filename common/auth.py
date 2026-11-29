"""Shared API-key authentication for the pipeline services."""
import hmac
import os

from fastapi import Header, HTTPException

API_KEY = os.getenv("PIPELINE_API_KEY", "")


async def verify_key(x_pipeline_key: str | None = Header(default=None)) -> None:
    """When a key is configured, every data endpoint requires it. Health stays public."""
    if not API_KEY:
        return
    if not x_pipeline_key or not hmac.compare_digest(x_pipeline_key, API_KEY):
        raise HTTPException(status_code=401, detail="invalid pipeline api key")
