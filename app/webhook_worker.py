from app.services.webhook_worker.app import main

__all__ = ["main"]


if __name__ == "__main__":
    import asyncio
    import contextlib

    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(main())
