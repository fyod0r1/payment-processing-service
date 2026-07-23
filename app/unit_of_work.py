from types import TracebackType
from typing import Protocol, Self

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.db import SessionLocal
from app.repositories import (
    OutboxRepository,
    OutboxRepositoryProtocol,
    PaymentRepository,
    PaymentRepositoryProtocol,
)


class UnitOfWork(Protocol):
    """Application transaction boundary exposing repository contracts."""

    payments: PaymentRepositoryProtocol
    outbox: OutboxRepositoryProtocol

    async def __aenter__(self) -> Self: ...

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None: ...

    async def flush(self) -> None: ...

    async def commit(self) -> None: ...

    async def rollback(self) -> None: ...

    async def refresh(self, instance: object) -> None: ...


class SqlAlchemyUnitOfWork:
    """SQLAlchemy session-backed unit of work.

    The unit of work owns the session lifecycle and transaction controls.
    Repositories created inside it share the same session but do not commit,
    rollback, or close it themselves.
    """

    payments: PaymentRepositoryProtocol
    outbox: OutboxRepositoryProtocol

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession] = SessionLocal,
    ) -> None:
        self._session_factory = session_factory

    async def __aenter__(self) -> Self:
        self.session = self._session_factory()
        self.payments = PaymentRepository(self.session)
        self.outbox = OutboxRepository(self.session)
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        if exc_type is not None:
            await self.rollback()
        await self.session.close()

    async def flush(self) -> None:
        await self.session.flush()

    async def commit(self) -> None:
        await self.session.commit()

    async def rollback(self) -> None:
        await self.session.rollback()

    async def refresh(self, instance: object) -> None:
        await self.session.refresh(instance)


def create_uow() -> SqlAlchemyUnitOfWork:
    return SqlAlchemyUnitOfWork()
