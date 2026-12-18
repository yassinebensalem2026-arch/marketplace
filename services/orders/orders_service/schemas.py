from datetime import datetime

from pydantic import BaseModel, Field


class OrderLineIn(BaseModel):
    product_id: int = Field(ge=1)
    quantity: int = Field(ge=1, le=100)


class OrderCreate(BaseModel):
    customer_id: int = Field(ge=1)
    lines: list[OrderLineIn] = Field(min_length=1, max_length=20)


class OrderLineOut(BaseModel):
    product_id: int
    quantity: int
    unit_price_cents: int


class OrderOut(BaseModel):
    id: int
    ref: str
    customer_id: int
    customer_name: str | None = None
    status: str
    total_cents: int
    failure_reason: str | None = None
    created_at: datetime
    lines: list[OrderLineOut] | None = None
