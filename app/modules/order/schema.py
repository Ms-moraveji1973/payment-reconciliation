from pydantic import BaseModel , Field , ConfigDict,field_validator
from datetime import datetime
from enum import Enum
from .models import OrderStatus
from app.core.config import get_settings

class OrderSchema(BaseModel):
    amount : int = Field(..., gt=0,description="The amount of the order must be grater than 0 :")
    @field_validator("amount")
    @classmethod
    def validate_amount(cls, v: int) -> int:
        settings = get_settings()
        if v < settings.MIN_ORDER_AMOUNT or v > settings.MAX_ORDER_AMOUNT:
            raise ValueError(
                f"The amount must be between {settings.MIN_ORDER_AMOUNT} and {settings.MAX_ORDER_AMOUNT}"
            )
        return v

class PaymentIntentResponseSchema(BaseModel):
    id: int
    status: OrderStatus
    base_amount: int
    exact_amount: int
    created_at: datetime
    expired_at: datetime
    model_config = ConfigDict(from_attributes=True)

class OrderResponseSchema(BaseModel):
    id : int
    user_id : int
    amount : int
    status : OrderStatus
    created_at : datetime
    payment_intent: PaymentIntentResponseSchema | None = None
    model_config = ConfigDict(from_attributes=True)


class SmsWebhookPayload(BaseModel):
    from_number : str
    content : str
    timestamp : int


class OrderPaymentResponse(BaseModel):
    id : int
    user_id : int
    status : OrderStatus
    model_config = ConfigDict(from_attributes=True)

class SmsWebhookPayloadResponse(BaseModel):
    status : str
    transaction_id : int


