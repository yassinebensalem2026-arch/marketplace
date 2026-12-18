# Market — guide d'exploitation et de démonstration

> Ancien README détaillé : comptes, scénarios de test, scénario de démonstration. Le README du dépôt est à la racine.

Quatre volets, un seul `docker compose` : **1 Stockage** (PostgreSQL + MongoDB) · **2 Data lake** (MinIO + Delta Lake, 4 zones, Spark) · **3 API** (6 microservices FastAPI, passerelle nginx, JWT, GraphQL, Prometheus/Grafana) · **4 Temps réel** (Kafka + Spark Structured Streaming, alerte rupture de stock).

> Guide d'équipe : [`docs/GUIDE.md`](docs/GUIDE.md) · Dossier technique (ADR inclus) : [`docs/Dossier_technique_Market.pdf`](docs/Dossier_technique_Market.pdf) · Notes de soutenance : [`docs/Soutenance_notes.md`](docs/Soutenance_notes.md)
> Toutes les commandes : `make help` (celles de la soutenance en premier).

## Démarrer (2 commandes)
```bash
make init     # crée .env avec des secrets aléatoires (jamais versionné)
make up       # docker compose up -d --build
```
Sans `make` : `cp .env.example .env`, remplacer les `change-me-…` par vos valeurs, puis `docker compose up -d --build`.
Prérequis : Docker (≈ 6 Go de RAM libres). Premier démarrage : quelques minutes (construction des images Spark, qui téléchargent leurs jars) ; les premiers chiffres du lac arrivent après ~2 min. `make creds` affiche les mots de passe générés.

## Adresses
| Interface | URL | Accès |
|---|---|---|
| **Accueil public + boutique** (catalogue sans compte, commande avec compte client) | http://localhost:8080 | `customer@market.test` |
| **Console Market (tableau de bord du personnel)** | http://localhost:8080/console.html | comptes ci-dessous |
| API GraphQL (catalogue) | http://localhost:8080/graphql | en-tête `Authorization: Bearer <JWT>` |
| Grafana (2 tableaux : plateforme, Kafka) | http://localhost:3000 | `admin` / `GRAFANA_PASSWORD` du `.env` (lecture seule sans connexion) |
| Prometheus (métriques, alertes) | http://localhost:9090 | — |
| Jaeger (traces) | http://localhost:16686 | — |
| MinIO (zones du lac) | http://localhost:9001 | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` du `.env` |

## Comptes de démonstration (mot de passe : `DEMO_USER_PASSWORD` du `.env`, voir `make creds`)
| Email | Rôle | Droits |
|---|---|---|
| `admin@market.test` | `admin` | tout : commandes, catalogue, stock, observabilité, utilisateurs |
| `catalog@market.test` | `catalog_manager` | vue d'ensemble + CRUD catalogue (GraphQL) |
| `analyst@market.test` | `analyst` | lecture : vue d'ensemble, commandes, catalogue, logistique, observabilité |
| `logistics@market.test` | `logistics` | lecture commandes/catalogue + gestion du stock |
| `customer@market.test` | `customer` | **page d'accueil** : http://localhost:8080 (commander, voir ses commandes). Le personnel est envoyé vers /console.html après connexion |

Le 5ᵉ rôle, `service_account`, est un jeton technique court utilisé entre services (non connectable).

## Pages, rôles et commandes

| Page | Pour qui | Détail |
|---|---|---|
| `/` accueil + boutique | tout le monde | catalogue visible **sans compte** (route publique `GET /v1/public/products`, lecture seule, débit limité) ; **commander exige un compte client connecté** (`customer@market.test`) |
| `/console.html` tableau de bord | personnel (`admin`, `catalog_manager`, `analyst`, `logistics`) | après connexion sur l'accueil, le personnel est redirigé ici ; un client qui ouvre cette page est renvoyé à l'accueil |

- Un compte du personnel ne peut pas commander depuis la boutique. Les commandes de la boutique sont rattachées au client démo n°1 (`SHOP_CUSTOMER_ID`).
- **Aucune commande au démarrage.** `make demo` lance le simulateur (~12 commandes/min, profil Compose `demo`), `make demo-stop` l'arrête. Les scripts `make demo-*` créent leurs propres commandes.
- Photos des produits : `./scripts/fetch_images.sh` télécharge 12 photos libres (Unsplash) dans `ui/img/`. Sans elles, la boutique affiche les icônes `ui/img/N.svg` (Tabler Icons, MIT).

## Scénarios de test (un par comportement)

| Commande | Ce qu'elle simule | PASS si |
|---|---|---|
| `make test-ratelimit` | rafale de connexions (limite 5 req/s) puis rafale d'appels API (100 req/s) | des `429` apparaissent, le débit lent passe en `200`, retour à `200` après une pause |
| `make test-auth` | sans jeton, jeton inventé, jeton falsifié, jeton **expiré**, mauvais mot de passe, refresh | `401` partout ; jeton valable 900 s ; refresh `200` ; un refresh token n'ouvre pas l'API |
| `make test-roles` | client, analyste, logistique, catalogue, admin face aux routes sensibles | `200` aux routes permises, `403` aux autres (aucune donnée modifiée) |
| `make test-public` | accueil sans compte, commande sans compte, en-têtes `X-User-Roles` usurpés | catalogue `200`, tout le reste `401`, vitrine en lecture seule |
| `make test-idempotency` | même commande 5 fois avec la même `Idempotency-Key` | une seule commande (`201` puis `200`, même numéro) |
| `make test-saga` | commande payée / **paiement refusé** (298 €) / **stock insuffisant** | `paid` ; `payment_failed` avec stock rendu ; `409` |
| `make test-concurrency` | 20 clients simultanés pour 5 unités (produit de test créé puis désactivé) | exactement 5 commandes acceptées, stock final 0, jamais négatif |
| `make test-shop` | visiteur → connexion client → commande → « Mes commandes » → vue admin | la commande est dans la liste du client et visible côté admin |
| `make scenarios` | les 8 ci-dessus, séparés par une pause de 3 s | récapitulatif PASS/FAIL |
| `make check` | invariants SQL + santé (gateway, accueil, catalogue, 401, tableau de bord, Prometheus, Grafana) | `OK` partout |

Chaque scénario affiche **la commande `curl` exécutée**, la réponse HTTP, puis `PASS` ou `FAIL` avec la valeur obtenue. Les scénarios sont indépendants : lancez celui que vous voulez montrer.

## Scénario de démonstration (≈ 20 min)
1. **JWT et rôles (401 / 403 / 200)** — connectez-vous en `analyst` : catalogue en lecture seule ; une modification renvoie 403. Reconnectez-vous en `admin`.
2. **Commande et saga** — onglet *Commandes* : « + Commande valide (89,99 €) » → payée, stock décrémenté. « + Commande refusée > 200 € (saga) » → paiement refusé, **le stock est rendu** (compensation). Trace dans Jaeger.
3. **Panne du service Stock (disjoncteur)** — `make demo-stock-down` (ou `docker compose stop inventory-service`) : les commandes échouent proprement, le disjoncteur Commandes → Stock s'ouvre ; *Observabilité* et Grafana l'affichent, l'alerte `ServiceDown` se déclenche. Relancez : tout revient.
4. **Paiement dégradé** — `make demo-payment` (latence et erreurs injectées) ; rétablir avec `scripts/demo/02_payment_degraded.sh off`.
5. **Catalogue MongoDB et GraphQL** — onglet *Catalogue* : créer un produit (crée aussi son stock par saga), le modifier, tenter de supprimer un produit déjà commandé (il est archivé).
6. **Alerte de rupture en temps réel** — `make demo-stockout` : un produit est ramené à 12 unités puis commandé en rafale ; l'alerte apparaît dans *Logistique* (et sur le topic `market.alerts`).
7. **Panne de Kafka** — `make demo-kafka-down` : Kafka est arrêté, les commandes passent quand même (201), les événements attendent dans l'outbox puis sont tous publiés au retour (zéro perte).
8. **Entrepôt saturé** — `make demo-saturation` : l'entrepôt de Marseille est rempli à 95 % ; l'alerte `warehouse_saturation` apparaît dans *Logistique* (stock remis ensuite).
9. **Panne de Spark et reprise** — `make demo-crash` : Spark est tué pendant le trafic, redémarre au checkpoint ; le retard (Grafana, tableau Kafka) monte puis retombe ; le script vérifie zéro doublon, zéro stock négatif.
10. **Data lake** — MinIO : buckets `raw`, `staging`, `curated`, `consumption`, `quarantine`. Onglet *Logistique* : catalogue de données, scores qualité, règles en échec. Time travel Delta :
   `docker compose exec lakehouse-batch python -m jobs.demo_time_travel --incident`
11. **Base de données** — `make explain` (index avant/après, élagage de partitions) puis `make restore-test` (sauvegarde restaurée et vérifiée).

**Parcours guidé :** `make soutenance` enchaîne 6 étapes (index, 8 scénarios d'API, paiement, Kafka, rupture, crash Spark) avec une explication avant chacune. Chaque démo repart d'un état propre (trafic arrêté, panne retirée, services relancés) : elles sont indépendantes. Remise à zéro : `make demo-reset` (légère) ou `make reset-all` (efface tout, demande confirmation).

## Tests
`make test` : 77 tests (services, saga, contrats, Spark local, pipeline du lac). Nécessite un PostgreSQL local (`scripts/init_test_db.sh`) et Java 17. La CI (`.github/workflows/ci.yml`) les rejoue.

## Organisation
`services/` microservices · `libs/market_common` code partagé · `contracts/` OpenAPI, GraphQL, événements · `data/` init PostgreSQL et Mongo · `lakehouse/` jobs Spark · `gateway/` nginx · `observability/` Prometheus et Grafana · `simulator/` trafic · `ui/` console · `docs/` dossier technique.

## Sécurité
Aucun secret dans le dépôt : tout vient de `.env` (ignoré par git) ; `.env.example` ne contient que des valeurs factices. La passerelle valide le jeton (401), chaque service revérifie le rôle (403).
