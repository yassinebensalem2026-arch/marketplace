from pydantic import BaseModel, Field

VALID_ROLES = ("admin", "catalog_manager", "analyst", "logistics", "service_account", "customer")


class LoginRequest(BaseModel):
    email: str = Field(min_length=3, max_length=200)
    password: str = Field(min_length=1, max_length=200)


class RefreshRequest(BaseModel):
    refresh_token: str


class ServiceTokenRequest(BaseModel):
    client_id: str
    client_secret: str


class TokenResponse(BaseModel):
    access_token: str
    refresh_token: str | None = None
    token_type: str = "Bearer"
    expires_in: int
    roles: list[str]


class UserOut(BaseModel):
    id: int
    email: str
    roles: list[str]
    is_service: bool
    active: bool


class UserCreate(BaseModel):
    email: str = Field(min_length=3, max_length=200)
    password: str = Field(min_length=8, max_length=200)
    roles: list[str] = Field(min_length=1)


class RoleAssign(BaseModel):
    user_id: int
    role: str


class Me(BaseModel):
    sub: str
    roles: list[str]
