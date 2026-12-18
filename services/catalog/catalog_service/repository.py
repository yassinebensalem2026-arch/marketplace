"""Accès MongoDB (PyMongo synchrone exécuté dans un thread). Collection `catalog` : un document par produit."""
import asyncio
import os
from datetime import datetime, timezone

from pymongo import ReturnDocument
from pymongo.errors import DuplicateKeyError

PUBLIC_FIELDS = {"_id": 0}


def connect(url: str, db_name: str = "market"):
    if url.startswith("mongomock://"):                      # tests unitaires sans serveur MongoDB
        import mongomock
        return mongomock.MongoClient()[db_name]
    from pymongo import MongoClient
    return MongoClient(url, serverSelectionTimeoutMS=3000)[db_name]


class CatalogRepo:
    def __init__(self, db):
        self.catalog, self.counters = db["catalog"], db["counters"]

    # --- lectures
    def find(self, search=None, category=None, include_archived=False, limit=50, offset=0):
        q: dict = {}
        if not include_archived:
            q["status"] = "active"
        if category:
            q["category"] = category
        if search:
            if os.environ.get("CATALOG_SEARCH_MODE", "text") == "regex":      # repli pour mongomock (pas de $text)
                import re
                rx = {"$regex": re.escape(search), "$options": "i"}
                q["$or"] = [{"name": rx}, {"description": rx}]
            else:
                q["$text"] = {"$search": search}                                # index texte (nom, description)
        return list(self.catalog.find(q, PUBLIC_FIELDS).sort("product_id", 1).skip(offset).limit(limit))

    def get(self, product_id: int):
        return self.catalog.find_one({"product_id": product_id}, PUBLIC_FIELDS)

    def by_ids(self, ids: list[int]):
        return list(self.catalog.find({"product_id": {"$in": ids}}, PUBLIC_FIELDS).sort("product_id", 1))

    def categories(self):
        return sorted(self.catalog.distinct("category", {"status": "active"}))

    # --- écritures
    def create(self, fields: dict) -> dict:
        seq = self.counters.find_one_and_update({"_id": "product_id"}, {"$inc": {"seq": 1}}, upsert=True, return_document=ReturnDocument.AFTER)["seq"]
        now = datetime.now(timezone.utc)
        doc = {"product_id": seq, "currency": "EUR", "status": "active", "created_at": now, "updated_at": now, **fields}
        try:
            self.catalog.insert_one(dict(doc))             # l'index unique sur product_id protège l'unicité
        except DuplicateKeyError:
            raise RuntimeError("product_id déjà utilisé")
        return doc

    def update(self, product_id: int, fields: dict):
        fields = {**fields, "updated_at": datetime.now(timezone.utc)}
        return self.catalog.find_one_and_update({"product_id": product_id}, {"$set": fields}, projection=PUBLIC_FIELDS, return_document=ReturnDocument.AFTER)

    def delete(self, product_id: int) -> bool:
        return self.catalog.delete_one({"product_id": product_id}).deleted_count == 1


async def run(fn, *args, **kwargs):
    return await asyncio.to_thread(fn, *args, **kwargs)
