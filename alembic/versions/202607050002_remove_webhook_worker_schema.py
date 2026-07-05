"""remove webhook worker schema

Revision ID: 202607050002
Revises: 202607050001
Create Date: 2026-07-05 00:00:00.000000
"""

from collections.abc import Sequence

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision: str = "202607050002"
down_revision: str | None = "202607050001"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)

    if "webhook_deliveries" in inspector.get_table_names():
        op.drop_index(
            "ix_webhook_deliveries_due",
            table_name="webhook_deliveries",
            if_exists=True,
        )
        op.drop_table("webhook_deliveries")

    postgresql.ENUM(name="webhook_delivery_status").drop(bind, checkfirst=True)

    op.execute("UPDATE payments SET status = 'pending' WHERE status = 'processing'")
    op.execute("ALTER TYPE payment_status RENAME TO payment_status_old")
    postgresql.ENUM(
        "pending",
        "succeeded",
        "failed",
        name="payment_status",
    ).create(bind, checkfirst=False)
    op.execute(
        "ALTER TABLE payments ALTER COLUMN status TYPE payment_status "
        "USING status::text::payment_status"
    )
    op.execute("DROP TYPE payment_status_old")


def downgrade() -> None:
    bind = op.get_bind()

    op.execute("ALTER TYPE payment_status RENAME TO payment_status_old")
    postgresql.ENUM(
        "pending",
        "processing",
        "succeeded",
        "failed",
        name="payment_status",
    ).create(bind, checkfirst=False)
    op.execute(
        "ALTER TABLE payments ALTER COLUMN status TYPE payment_status "
        "USING status::text::payment_status"
    )
    op.execute("DROP TYPE payment_status_old")

    webhook_delivery_status = postgresql.ENUM(
        "pending",
        "delivered",
        "failed",
        name="webhook_delivery_status",
        create_type=False,
    )
    postgresql.ENUM(
        "pending",
        "delivered",
        "failed",
        name="webhook_delivery_status",
    ).create(bind, checkfirst=True)

    op.create_table(
        "webhook_deliveries",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("payment_id", sa.Uuid(), nullable=False),
        sa.Column("webhook_url", sa.String(length=2048), nullable=False),
        sa.Column("payload", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("status", webhook_delivery_status, nullable=False),
        sa.Column("attempts", sa.Integer(), server_default="0", nullable=False),
        sa.Column(
            "next_attempt_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column("last_error", sa.Text(), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column("delivered_at", sa.DateTime(timezone=True), nullable=True),
        sa.ForeignKeyConstraint(["payment_id"], ["payments.id"], ondelete="CASCADE"),
        sa.UniqueConstraint("payment_id", name="uq_webhook_deliveries_payment_id"),
    )
    op.create_index(
        "ix_webhook_deliveries_due",
        "webhook_deliveries",
        ["status", "next_attempt_at"],
    )
