import json
import os

import httpx
import pytest
from httpx import ASGITransport, MockTransport, Response

os.environ["MONGO_URL"] = "mongomock://"
os.environ["CATALOG_SEARCH_MODE"] = "regex"

from testsupport import running

from catalog_service.main import app
from market_common.resilience import ServiceClient


class FakeInventory:
    """Simule le service Stock : un dictionnaire product_id -> quantité + produits déjà commandés."""

    def __init__(self):
        self.stock, self.ordered, self.calls, self.down = {}, set(), [], False

    def __call__(self, request: httpx.Request) -> Response:
        self.calls.append((request.method, request.url.path, request.url.query.decode()))
        if self.down:
            return Response(503, json={"code": "down"})
        path = request.url.path
        if request.method == "GET" and path == "/v1/inventory":
            ids = [int(x) for x in request.url.params["product_ids"].split(",")]
            return Response(200, json=[{"product_id": i, "quantity": self.stock[i]} for i in ids if i in self.stock])
        pid = int(path.rsplit("/", 1)[1])
        if request.method == "PUT":
            self.stock[pid] = json.loads(request.content)["quantity"]
            return Response(200, json={"product_id": pid, "quantity": self.stock[pid]})
        if request.method == "GET":
            return Response(200, json={"product_id": pid, "quantity": self.stock.get(pid, 0), "ever_reserved": pid in self.ordered}) if pid in self.stock else Response(404, json={})
        if request.method == "DELETE":
            self.stock.pop(pid, None)
            return Response(204)
        return Response(405)


@pytest.fixture
async def ctx():
    inv = FakeInventory()
    async with running(app):
        await app.state.inventory.aclose()
        app.state.inventory = ServiceClient("catalog-service", "inventory", "http://inventory", None, retries=0, transport=MockTransport(inv))
        for n, (name, cat, price) in enumerate([("Casque audio Aria X", "Audio", 8999), ("Sneakers Urban Run", "Chaussures", 7400), ("Chargeur 65 W", "Accessoires", 2490)]):
            d = app.state.repo.create({"name": name, "category": cat, "price_cents": price, "description": "desc " + name, "attributes": {"k": n}})
            inv.stock[d["product_id"]] = 10 * (n + 1)
        async with httpx.AsyncClient(transport=ASGITransport(app=app), base_url="http://catalog") as c:
            yield c, inv


async def gql(client, query, headers=None, variables=None):
    r = await client.post("/graphql", json={"query": query, "variables": variables or {}}, headers=headers or {})
    return r


async def test_requires_authentication_on_every_request(ctx, bearer):
    client, _ = ctx
    assert (await gql(client, "{ categories }")).status_code == 401
    assert (await gql(client, "{ categories }", {"Authorization": "Bearer " + bearer("admin")["Authorization"][7:-2] + "xx"})).status_code == 401
    ok = await gql(client, "{ categories }", bearer("analyst"))
    assert ok.status_code == 200 and "Audio" in ok.json()["data"]["categories"]


async def test_read_catalog_with_free_attributes_and_stock_via_dataloader(ctx, bearer):
    client, inv = ctx
    q = "{ products { productId name category priceCents attributes stock } }"
    r = await gql(client, q, bearer("analyst"))
    data = r.json()["data"]["products"]
    assert len(data) == 3 and data[0]["attributes"] == {"k": 0} and [p["stock"] for p in data] == [10, 20, 30]
    assert sum(1 for c in inv.calls if c[1] == "/v1/inventory") == 1       # N produits = UN appel au service Stock (DataLoader)


async def test_public_showcase_needs_no_login_and_exposes_only_display_fields(ctx):
    client, _ = ctx
    r = await client.get("/v1/public/products")
    assert r.status_code == 200 and len(r.json()) == 3
    first = r.json()[0]
    assert set(first) == {"productId", "name", "description", "category", "priceCents", "currency", "stock"} and first["stock"] == 10
    assert [p["name"] for p in (await client.get("/v1/public/products", params={"search": "Chargeur"})).json()] == ["Chargeur 65 W"]


async def test_shop_customer_can_read_catalog_but_not_modify(ctx, bearer):
    client, _ = ctx
    q = "{ products(limit: 100) { productId name description category priceCents currency status stock } }"
    r = await gql(client, q, bearer("customer"))
    assert "errors" not in r.json() and len(r.json()["data"]["products"]) == 3
    m = 'mutation { deleteProduct(productId: 1) { productId } }'
    assert "FORBIDDEN" in (await gql(client, m, bearer("customer"))).json()["errors"][0]["message"]


async def test_client_chooses_fields_and_filters(ctx, bearer):
    client, _ = ctx
    r = await gql(client, '{ products(category: "Audio") { name } }', bearer("analyst"))
    assert r.json()["data"]["products"] == [{"name": "Casque audio Aria X"}]
    r = await gql(client, '{ products(search: "chargeur") { name } }', bearer("analyst"))
    assert r.json()["data"]["products"] == [{"name": "Chargeur 65 W"}]


async def test_catalog_degrades_gracefully_when_stock_service_is_down(ctx, bearer):
    client, inv = ctx
    inv.down = True
    r = await gql(client, "{ products { name stock } }", bearer("analyst"))
    body = r.json()
    assert r.status_code == 200 and "errors" not in body and all(p["stock"] is None for p in body["data"]["products"])


async def test_mutations_forbidden_for_read_only_roles(ctx, bearer):
    client, _ = ctx
    m = 'mutation { createProduct(input: {name: "Nouveau produit", category: "Audio", priceCents: 1000, initialStock: 5}) { productId } }'
    for role in ("analyst", "logistics", "service_account"):
        body = (await gql(client, m, bearer(role))).json()
        assert body["errors"][0]["message"].startswith("FORBIDDEN"), role
    assert "errors" not in (await gql(client, m, bearer("catalog_manager"))).json()


async def test_create_product_creates_stock_and_compensates_on_failure(ctx, bearer):
    client, inv = ctx
    m = 'mutation { createProduct(input: {name: "Enceinte Test", category: "Audio", priceCents: 5900, initialStock: 25, attributes: {autonomie_h: 12}}) { productId stock attributes } }'
    body = (await gql(client, m, bearer("admin"))).json()["data"]["createProduct"]
    assert body["stock"] == 25 and body["attributes"] == {"autonomie_h": 12} and inv.stock[body["productId"]] == 25
    inv.down = True                                     # le service Stock tombe : le produit doit être annulé (saga)
    before = len(app.state.repo.find(include_archived=True))
    err = (await gql(client, m, bearer("admin"))).json()
    assert err["errors"][0]["message"].startswith("STOCK_CREATION_FAILED")
    assert len(app.state.repo.find(include_archived=True)) == before


async def test_validation_errors(ctx, bearer):
    client, _ = ctx
    bad = 'mutation { createProduct(input: {name: "ab", category: "Audio", priceCents: 0, initialStock: 1}) { productId } }'
    assert (await gql(client, bad, bearer("admin"))).json()["errors"][0]["message"].startswith("VALIDATION")


async def test_update_archive_restore_and_delete_rules(ctx, bearer):
    client, inv = ctx
    h = bearer("catalog_manager")
    pid = app.state.repo.find()[0]["product_id"]
    up = (await gql(client, f'mutation {{ updateProduct(productId: {pid}, input: {{priceCents: 9999}}) {{ priceCents name }} }}', h)).json()
    assert up["data"]["updateProduct"] == {"priceCents": 9999, "name": "Casque audio Aria X"}
    arch = (await gql(client, f"mutation {{ archiveProduct(productId: {pid}) {{ status }} }}", h)).json()
    assert arch["data"]["archiveProduct"]["status"] == "inactive"
    assert pid not in [p["product_id"] for p in app.state.repo.find()]
    await gql(client, f"mutation {{ restoreProduct(productId: {pid}) {{ status }} }}", h)
    # produit déjà commandé : « supprimer » = archiver
    inv.ordered.add(pid)
    d = (await gql(client, f"mutation {{ deleteProduct(productId: {pid}) {{ deleted archived message }} }}", h)).json()["data"]["deleteProduct"]
    assert d["deleted"] is False and d["archived"] is True
    assert app.state.repo.get(pid)["status"] == "inactive"
    # produit jamais commandé : suppression réelle (Mongo + stock)
    other = app.state.repo.find()[0]["product_id"]
    d2 = (await gql(client, f"mutation {{ deleteProduct(productId: {other}) {{ deleted archived }} }}", h)).json()["data"]["deleteProduct"]
    assert d2 == {"deleted": True, "archived": False}
    assert app.state.repo.get(other) is None and other not in inv.stock
