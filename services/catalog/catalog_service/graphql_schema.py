"""Schéma GraphQL (Strawberry) — doit rester conforme à contracts/graphql/catalog.graphql."""
import logging

import strawberry
from strawberry.dataloader import DataLoader
from strawberry.permission import BasePermission
from strawberry.scalars import JSON
from strawberry.types import Info

from market_common.resilience import DownstreamError

from .repository import run

log = logging.getLogger("catalog")


class CatalogWriter(BasePermission):
    message = "FORBIDDEN: rôle admin ou catalog_manager requis"

    def has_permission(self, source, info: Info, **kwargs) -> bool:
        ok = info.context["principal"].has_any("admin", "catalog_manager")
        if not ok:
            log.warning("access_denied", extra={"status": 403, "user": info.context["principal"].sub, "action": f"graphql {info.field_name}"})
        return ok


def _iso(v) -> str:
    return v.isoformat() if hasattr(v, "isoformat") else str(v)


@strawberry.type
class Product:
    product_id: int
    name: str
    description: str | None
    category: str
    price_cents: int
    currency: str
    status: str
    attributes: JSON
    created_at: str
    updated_at: str

    @strawberry.field
    async def stock(self, info: Info) -> int | None:
        """Résolu par DataLoader : N produits = 1 seul appel au service Stock. Dégradation douce si Stock est en panne."""
        return await info.context["stock_loader"].load(self.product_id)


def to_product(d: dict) -> Product:
    return Product(product_id=d["product_id"], name=d["name"], description=d.get("description"), category=d["category"],
                   price_cents=d["price_cents"], currency=d.get("currency", "EUR"), status=d["status"],
                   attributes=d.get("attributes") or {}, created_at=_iso(d["created_at"]), updated_at=_iso(d["updated_at"]))


@strawberry.input
class ProductInput:
    name: str
    category: str
    price_cents: int
    initial_stock: int
    description: str | None = None
    attributes: JSON | None = None


@strawberry.input
class ProductUpdateInput:
    name: str | None = None
    category: str | None = None
    price_cents: int | None = None
    description: str | None = None
    attributes: JSON | None = None


@strawberry.type
class DeleteResult:
    product_id: int
    deleted: bool
    archived: bool
    message: str


def _check_fields(name=None, price_cents=None, category=None):
    if name is not None and not (3 <= len(name.strip()) <= 80):
        raise ValueError("VALIDATION: le nom doit contenir entre 3 et 80 caractères")
    if price_cents is not None and price_cents <= 0:
        raise ValueError("VALIDATION: le prix doit être supérieur à 0")
    if category is not None and not category.strip():
        raise ValueError("VALIDATION: la catégorie est obligatoire")


def make_stock_loader(inventory) -> DataLoader:
    async def batch(ids: list[int]) -> list[int | None]:
        try:
            r = await inventory.request("GET", "/v1/inventory", params={"product_ids": ",".join(map(str, ids))})
            r.raise_for_status()
            by_id = {row["product_id"]: row["quantity"] for row in r.json()}
        except (DownstreamError, Exception) as exc:        # le catalogue reste disponible sans le stock
            log.warning("stock_unavailable", extra={"error": str(exc)})
            return [None] * len(ids)
        return [by_id.get(i) for i in ids]
    return DataLoader(load_fn=batch)


async def _set_status(info: Info, product_id: int, status: str) -> Product:
    doc = await run(info.context["repo"].update, product_id, {"status": status})
    if not doc:
        raise ValueError("NOT_FOUND: produit introuvable")
    return to_product(doc)


@strawberry.type
class Query:
    @strawberry.field
    async def products(self, info: Info, search: str | None = None, category: str | None = None,
                       include_archived: bool = False, limit: int = 50, offset: int = 0) -> list[Product]:
        limit = max(1, min(limit, 200))
        return [to_product(d) for d in await run(info.context["repo"].find, search, category, include_archived, limit, max(0, offset))]

    @strawberry.field
    async def product(self, info: Info, product_id: int) -> Product | None:
        d = await run(info.context["repo"].get, product_id)
        return to_product(d) if d else None

    @strawberry.field
    async def products_by_ids(self, info: Info, ids: list[int]) -> list[Product]:
        return [to_product(d) for d in await run(info.context["repo"].by_ids, ids[:200])]

    @strawberry.field
    async def categories(self, info: Info) -> list[str]:
        return await run(info.context["repo"].categories)


@strawberry.type
class Mutation:
    @strawberry.mutation(permission_classes=[CatalogWriter])
    async def create_product(self, info: Info, input: ProductInput) -> Product:
        _check_fields(input.name, input.price_cents, input.category)
        if input.initial_stock < 0:
            raise ValueError("VALIDATION: le stock initial doit être >= 0")
        repo, inventory = info.context["repo"], info.context["inventory"]
        doc = await run(repo.create, {"name": input.name.strip(), "category": input.category.strip(), "price_cents": input.price_cents,
                                      "description": input.description or "", "attributes": input.attributes or {}})
        try:                                              # étape 2 de la saga : créer la ligne de stock
            r = await inventory.request("PUT", f"/v1/inventory/{doc['product_id']}", json={"warehouse_id": 1, "quantity": input.initial_stock})
            r.raise_for_status()
        except Exception as exc:                          # compensation : on annule le produit
            await run(repo.delete, doc["product_id"])
            log.error("create_product_compensated", extra={"product_id": doc["product_id"], "error": str(exc)})
            raise ValueError("STOCK_CREATION_FAILED: produit annulé car le stock n'a pas pu être créé")
        info.context["stock_loader"].prime(doc["product_id"], input.initial_stock)
        return to_product(doc)

    @strawberry.mutation(permission_classes=[CatalogWriter])
    async def update_product(self, info: Info, product_id: int, input: ProductUpdateInput) -> Product:
        fields = {k: v for k, v in {"name": input.name, "category": input.category, "price_cents": input.price_cents,
                                    "description": input.description, "attributes": input.attributes}.items() if v is not None}
        _check_fields(fields.get("name"), fields.get("price_cents"), fields.get("category"))
        doc = await run(info.context["repo"].update, product_id, fields)
        if not doc:
            raise ValueError("NOT_FOUND: produit introuvable")
        return to_product(doc)

    @strawberry.mutation(permission_classes=[CatalogWriter])
    async def archive_product(self, info: Info, product_id: int) -> Product:
        return await _set_status(info, product_id, "inactive")

    @strawberry.mutation(permission_classes=[CatalogWriter])
    async def restore_product(self, info: Info, product_id: int) -> Product:
        return await _set_status(info, product_id, "active")

    @strawberry.mutation(permission_classes=[CatalogWriter])
    async def delete_product(self, info: Info, product_id: int) -> DeleteResult:
        """Produit déjà commandé : on l'archive (l'historique des commandes reste cohérent). Sinon : suppression."""
        repo, inventory = info.context["repo"], info.context["inventory"]
        if await run(repo.get, product_id) is None:
            raise ValueError("NOT_FOUND: produit introuvable")
        try:
            r = await inventory.request("GET", f"/v1/inventory/{product_id}")
            ordered = r.status_code == 200 and r.json().get("ever_reserved", False)
            if r.status_code not in (200, 404):
                raise DownstreamError("inventory", f"HTTP {r.status_code}")
        except DownstreamError:
            raise ValueError("STOCK_UNAVAILABLE: impossible de vérifier si le produit a été commandé, suppression refusée")
        if ordered:
            await run(repo.update, product_id, {"status": "inactive"})
            return DeleteResult(product_id=product_id, deleted=False, archived=True,
                                message="Produit déjà commandé : archivé au lieu d'être supprimé")
        if r.status_code == 200:
            d = await inventory.request("DELETE", f"/v1/inventory/{product_id}")
            if d.status_code not in (204, 404):
                raise ValueError("STOCK_DELETE_FAILED: suppression du stock impossible")
        await run(repo.delete, product_id)
        return DeleteResult(product_id=product_id, deleted=True, archived=False, message="Produit et stock supprimés")


schema = strawberry.Schema(query=Query, mutation=Mutation)
