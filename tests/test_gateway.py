import pytest

from app.gateway import process_payment
from app.models import PaymentStatus


@pytest.mark.asyncio
async def test_process_payment_returns_succeeded_for_successful_gateway(monkeypatch):
    monkeypatch.setattr("app.gateway.asyncio.sleep", lambda _: _noop())
    monkeypatch.setattr("app.gateway.random.uniform", lambda _start, _end: 2)
    monkeypatch.setattr("app.gateway.random.random", lambda: 0.89)

    assert await process_payment() == PaymentStatus.succeeded


@pytest.mark.asyncio
async def test_process_payment_returns_failed_for_gateway_decline(monkeypatch):
    monkeypatch.setattr("app.gateway.asyncio.sleep", lambda _: _noop())
    monkeypatch.setattr("app.gateway.random.uniform", lambda _start, _end: 2)
    monkeypatch.setattr("app.gateway.random.random", lambda: 0.91)

    assert await process_payment() == PaymentStatus.failed


async def _noop():
    return None

