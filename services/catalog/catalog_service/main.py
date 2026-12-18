import asyncio
import logging

from fastapi import Request
from strawberry.fastapi import GraphQLRouter

from market_common.app import create_app
from market_common.config import env
from market_common.resilience import ServiceClient, ServiceTokenProvider
from market_common.security import principal_from_request

from .graphql_schema import make_stock_loader, schema
from .repository import CatalogRepo, connect, run

SERVICE = "catalog-service"
log = logging.getLogger("catalog")


async def startup(app):
    app.state.repo = CatalogRepo(connect(env("MONGO_URL", required=True)))
    provider = ServiceTokenProvider(env("AUTH_URL", "http://auth-service:8000"), "svc:catalog-api", env("SVC_CATALOG_SECRET", ""))
    app.state.inventory = ServiceClient(SERVICE, "inventory", env("INVENTORY_URL", "http://inventory-service:8000"), provider, timeout=2.0, retries=1)


async def shutdown(app):
    await app.state.inventory.aclose()


async def readiness(app):
    import asyncio
    await asyncio.to_thread(app.state.repo.counters.find_one, {"_id": "product_id"})


async def get_context(request: Request):
    """Authentification sur CHAQUE requête GraphQL (401 si jeton absent/expiré) ; l'autorisation se fait champ par champ."""
    principal = principal_from_request(request, SERVICE)
    inventory = request.app.state.inventory
    return {"principal": principal, "repo": request.app.state.repo, "inventory": inventory, "stock_loader": make_stock_loader(inventory)}


app = create_app(SERVICE, "Market — Catalog GraphQL API", startup, shutdown, readiness)
app.include_router(GraphQLRouter(schema, context_getter=get_context, graphql_ide=None), prefix="/graphql")


@app.get("/v1/public/products", tags=["public"])
async def public_products(request: Request, search: str | None = None, category: str | None = None, limit: int = 100):
    """Vitrine : catalogue actif en lecture seule, SANS authentification (la passerelle limite le débit).
    Seuls les champs d'affichage sont exposés ; commander, elle, exige un compte client connecté."""
    docs = await run(request.app.state.repo.find, search, category, False, max(1, min(limit, 200)), 0)
    loader = make_stock_loader(request.app.state.inventory)
    stocks = await asyncio.gather(*[loader.load(d["product_id"]) for d in docs])
    return [{"productId": d["product_id"], "name": d["name"], "description": d.get("description"), "category": d["category"],
             "priceCents": d["price_cents"], "currency": d.get("currency", "EUR"), "stock": st} for d, st in zip(docs, stocks)]
