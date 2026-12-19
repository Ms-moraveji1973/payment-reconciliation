
from sqlalchemy import (DateTime, Integer, BigInteger, String, func,
                        Enum as sqlalchemyEnum,
                        ForeignKey,
                        Boolean,
                        Index,
                        text,
                        UniqueConstraint,
                        Text,
                        ColumnElement
                        )
from sqlalchemy.orm import Mapped, mapped_column ,relationship
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.hybrid import hybrid_property
from enum import Enum
from typing import Any
from datetime import datetime, timezone

from app.db.base import Base

class OrderStatus(str,Enum):
    PENDING = "PENDING"
    REVIEWED = "REVIEWED"
    PAID = "PAID"
    FAILED = "FAILED"
    EXPIRED = "EXPIRED"

class EventStatus(str,Enum):
    PENDING = "PENDING"
    PROCESSING = "PROCESSING"
    PUBLISHED = "PUBLISHED"
    FAILED = "FAILED"


class Order(Base):
    __tablename__ = "orders"

    id : Mapped[int] = mapped_column(Integer,primary_key=True,autoincrement=True)
    user_id : Mapped[int] = mapped_column(ForeignKey("users.id", ondelete="CASCADE"),nullable=False,index=True)
    status : Mapped[Enum] = mapped_column(sqlalchemyEnum(OrderStatus),default=OrderStatus.PENDING)
    amount : Mapped[int] = mapped_column(BigInteger,nullable=False)
    created_at : Mapped[datetime] = mapped_column(DateTime(timezone=True),server_default=func.now(),
                                                nullable=False)
    user: Mapped["User"] = relationship("User",back_populates="orders")
    payment_intent: Mapped["PaymentIntent"] = relationship("PaymentIntent",back_populates='order')



class PaymentIntent(Base):
    __tablename__ = "payment_intent"
    id : Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    order_id : Mapped[int] = mapped_column(ForeignKey("orders.id", ondelete="CASCADE"),nullable=False,index=True)
    status : Mapped[Enum] = mapped_column(sqlalchemyEnum(OrderStatus),index=True)
    base_amount : Mapped[int] = mapped_column(BigInteger, nullable=False)
    exact_amount : Mapped[int] = mapped_column(BigInteger, index=True)
    created_at : Mapped[datetime] = mapped_column(DateTime(timezone=True),server_default=func.now(),
                                                nullable=False)
    expired_at : Mapped[datetime] = mapped_column(DateTime(timezone=True),server_default=text("CURRENT_TIMESTAMP + INTERVAL '2 day'"),
                                                  nullable=False)
    sms_transaction_id: Mapped[int | None] = mapped_column(ForeignKey("sms_transactions.id", ondelete="SET NULL"), nullable=True, unique=True, index=True)
    sms_transaction: Mapped["SMSTransaction"] = relationship("SMSTransaction")
    order : Mapped["Order"] = relationship("Order",back_populates="payment_intent")
    __table_args__ = (
                Index(
                    'idx_pending_price',
                    exact_amount,
                    unique=True,
                    postgresql_where=text("status = 'PENDING'")
                    ),
                Index(
                    "idx_payment_intent_pending_expired_at",
                    expired_at,
                    postgresql_where=text("status = 'PENDING'"),
                ),
                )

    @hybrid_property
    def is_expired(self) -> bool:
        return datetime.now(timezone.utc) > self.expired_at

    @is_expired.inplace.expression
    @classmethod
    def _is_expired_expression(cls) -> ColumnElement[bool]:
        return func.now() > cls.expired_at



class SMSTransaction(Base):
    __tablename__ = "sms_transactions"
    id : Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    sms_amount : Mapped[int] = mapped_column(BigInteger,nullable=False)
    sms_inventory : Mapped[int] = mapped_column(BigInteger, nullable=False)
    sms_date : Mapped[str] = mapped_column(String(10), nullable=False)
    sms_time : Mapped[str] = mapped_column(String(5),nullable=False)
    webhook_payload : Mapped[dict] = mapped_column(JSONB,nullable=False)

    __table_args__ = (
        UniqueConstraint(
            "sms_amount",
            "sms_inventory",
            "sms_date",
            "sms_time",
            name="uq_sms_amount_inventory_date_time"
            ),
        )


class OutBoxOrderEvent(Base):
    __tablename__ = "outbox_order_event"
    id : Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    status : Mapped[EventStatus] = mapped_column(sqlalchemyEnum(EventStatus), nullable=False, default=EventStatus.PENDING)
    data: Mapped[dict[str, Any]] = mapped_column(
        JSONB,
        nullable=False,
    )
    created_at : Mapped[datetime] = mapped_column(DateTime(timezone=True),server_default=func.now(),
                                                nullable=False)
    retry_count: Mapped[int] = mapped_column(Integer, default=0, nullable=True)
    locked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    __table_args__ = (
        Index(
            'idx_outbox_pending_created_at',
            created_at,
            postgresql_where=text("status = 'PENDING'")
            ),
        Index(
            "idx_outbox_processing_locked_at",
            locked_at,
            postgresql_where=text("status = 'PROCESSING'"),
        ),
    )