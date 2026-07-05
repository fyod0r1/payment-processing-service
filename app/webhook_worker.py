import asyncio
import contextlib

from app.services.webhook_deliveries import run_webhook_worker


async def main() -> None:
    stop_event = asyncio.Event()
    try:
        await run_webhook_worker(stop_event)
    finally:
        stop_event.set()


if __name__ == "__main__":
    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(main())
