"""Contract-first : le code doit respecter les contrats écrits avant lui (OpenAPI, GraphQL, enveloppe d'événements)."""
import json
from pathlib import Path

import pytest
import yaml
from graphql import build_schema, parse
from jsonschema import Draft202012Validator

from auth_service.main import app as auth_app
from catalog_service.graphql_schema import schema as gql_schema
from dashboard_service.main import app as dashboard_app
from inventory_service.main import app as inventory_app
from market_common.events import make_event
from orders_service.main import app as orders_app
from payments_service.main import app as payments_app

CONTRACTS = Path(__file__).parent.parent / "contracts"
METHODS = {"get", "post", "put", "delete", "patch"}


def operations(spec: dict) -> dict[tuple[str, str], dict]:
    return {(path, m.upper()): op for path, item in spec["paths"].items() for m, op in item.items() if m in METHODS and path.startswith("/v1")}


@pytest.mark.parametrize("name,app", [("auth", auth_app), ("orders", orders_app), ("inventory", inventory_app),
                                      ("payments", payments_app), ("dashboard", dashboard_app)])
def test_openapi_contract_matches_implementation(name, app):
    contract = operations(yaml.safe_load((CONTRACTS / "openapi" / f"{name}.v1.yaml").read_text()))
    implemented = operations(app.openapi())
    assert set(implemented) == set(contract), f"écart contrat/code : {set(implemented) ^ set(contract)}"
    for key, op in implemented.items():     # chaque code de succès implémenté est déclaré dans le contrat
        declared = set(contract[key]["responses"])
        assert any(code in declared for code in op["responses"] if code.startswith("2")), key
    for key, op in contract.items():        # chaque opération protégée déclare 401 et sa sécurité
        if op.get("security"):
            assert "401" in op["responses"], key


def test_every_contract_operation_declares_bearer_security():
    for f in (CONTRACTS / "openapi").glob("*.yaml"):
        spec = yaml.safe_load(f.read_text())
        assert spec["components"]["securitySchemes"]["bearerAuth"]["scheme"] == "bearer"
        for (path, method), op in operations(spec).items():
            if path not in ("/v1/auth/login", "/v1/auth/refresh", "/v1/auth/service-token"):
                assert op.get("security") == [{"bearerAuth": []}], (f.name, path, method)


def sdl_shape(schema_sdl: str) -> dict:
    """{type: {champ: (args...)}} pour comparer contrat et implémentation sans dépendre du formatage."""
    s = build_schema(schema_sdl)
    out = {}
    for name, t in s.type_map.items():
        if name.startswith("__") or not hasattr(t, "fields"):
            continue
        out[name] = {f: tuple(sorted(getattr(fd, "args", {}) or {})) if hasattr(fd, "args") else () for f, fd in t.fields.items()}
    return out


def test_graphql_schema_matches_contract():
    contract_sdl = (CONTRACTS / "graphql" / "catalog.graphql").read_text()
    contract, implemented = sdl_shape(contract_sdl), sdl_shape(gql_schema.as_str())
    for type_name, fields in contract.items():
        assert type_name in implemented, f"type manquant : {type_name}"
        assert fields == implemented[type_name], f"{type_name}: contrat {fields} != code {implemented[type_name]}"
    assert set(implemented) == set(contract)


def test_event_envelope_schema_validates_real_events():
    validator = Draft202012Validator(json.loads((CONTRACTS / "events" / "envelope.schema.json").read_text()))
    ok = make_event("stock_changed", {"product_id": 1, "warehouse_id": 1, "delta": -2, "quantity_after": 8, "reason": "reserved",
                                      "warehouse_units": 100, "warehouse_capacity": 120, "order_id": 5}, "inventory-service")
    assert not list(validator.iter_errors(ok))
    bad = make_event("stock_changed", {"product_id": 1}, "inventory-service")
    assert list(validator.iter_errors(bad))
    order = make_event("order_paid", {"order_id": 1, "customer_id": 1, "total_cents": 100, "status": "paid", "lines": []}, "orders-service")
    assert not list(validator.iter_errors(order))
