# Topics Kafka

| Topic | Producteur | Clé (partitionnement) | Événements | Consommateurs |
|---|---|---|---|---|
| `market.orders` | orders-service (outbox) | `order_id` | `order_paid`, `order_payment_failed`, `order_rejected` | Spark Streaming (KPIs, alerte paiement), lac (raw) |
| `market.stock` | inventory-service (outbox) | `warehouse_id` | `stock_changed` | Spark Streaming (vitesse de vente, rupture, remplissage), lac (raw) |
| `market.deliveries` | orders-service (outbox) | `order_id` | `delivery_status_changed` | lac (raw) |
| `market.clickstream` | simulator | `user_id` | `page_view`, `add_to_cart`, `search` | Spark Streaming (trafic), lac (raw) |
| `market.alerts` | Spark Streaming | `type:entity` | alertes (rupture, saturation, paiements) | outils d'alerte aval |

Toutes les messages suivent `envelope.schema.json`. Les consommateurs dédupliquent sur `event_id`.
