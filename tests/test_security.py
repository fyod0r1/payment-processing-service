import pytest
from fastapi import HTTPException

from app.security import require_api_key


@pytest.mark.asyncio
async def test_require_api_key_accepts_configured_key():
    assert await require_api_key("change-me") is None


@pytest.mark.asyncio
async def test_require_api_key_rejects_invalid_key():
    with pytest.raises(HTTPException) as exc_info:
        await require_api_key("wrong")

    assert exc_info.value.status_code == 401
    assert exc_info.value.detail == "Invalid API key"

