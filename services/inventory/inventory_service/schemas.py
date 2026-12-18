from pydantic import BaseModel, Field


class StockLevel(BaseModel):
    product_id: int
    quantity: int


class WarehouseStock(BaseModel):
    warehouse_id: int
    quantity: int


class ProductStock(BaseModel):
    product_id: int
    quantity: int
    warehouses: list[WarehouseStock]
    ever_reserved: bool


class StockUpdate(BaseModel):
    warehouse_id: int = Field(default=1, ge=1)
    quantity: int = Field(ge=0)


class ReservationLine(BaseModel):
    product_id: int = Field(ge=1)
    quantity: int = Field(ge=1, le=1000)


class ReservationRequest(BaseModel):
    order_id: int = Field(ge=1)
    lines: list[ReservationLine] = Field(min_length=1, max_length=50)


class ReservationOut(BaseModel):
    order_id: int
    status: str
    lines: list[dict]
    duplicate: bool = False


class ReleaseOut(BaseModel):
    order_id: int
    released: bool


class ConfirmOut(BaseModel):
    order_id: int
    confirmed: bool


class WarehouseOut(BaseModel):
    id: int
    name: str
    capacity_units: int
    used_units: int
    fill_rate_pct: float
    status: str
