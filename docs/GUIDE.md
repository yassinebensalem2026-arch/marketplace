# Market — personal guide (run it, check it, explain it)

This note is for the team. Part A: run it. Part B: check each part of the TP. Part C: what each piece is, in plain words, to present it. Part D: a 20-minute demo script. Part E: questions the jury may ask.

---

## A. Run it

**You need:** Docker Desktop running, about 6–8 GB of RAM given to Docker, and a terminal in the project folder.

```bash
make init        # creates the .env file with random passwords (never committed)
make up          # docker compose up -d --build
make creds       # prints the passwords you need
docker compose ps
```

Without `make`: `python3 scripts/make_env.py`, then `docker compose up -d --build`.

- The first start takes 5–15 minutes (Spark images download their jars). Later starts take about 1–2 minutes.
- When ready, `docker compose ps` shows about 18 running containers. `kafka-init` and `minio-init` show "Exited (0)": that is normal, they only create topics and buckets once.
- Lake numbers appear after about 2 minutes.

| What | Address |
|---|---|
| Home page + shop (public catalogue, customer login to order) | http://localhost:8080 |
| Staff dashboard (console) | http://localhost:8080/console.html |
| Grafana | http://localhost:3000 (admin / password from `make creds`) |
| Prometheus | http://localhost:9090 |
| Jaeger (traces) | http://localhost:16686 |
| MinIO (lake) | http://localhost:9001 |

**Accounts** (password = `DEMO_USER_PASSWORD`, shown by `make creds`): `admin@market.test`, `catalog@market.test`, `analyst@market.test`, `logistics@market.test`, `customer@market.test` (home page / shop: http://localhost:8080; staff are redirected to /console.html).

**Stop / reset:** `make down` stops. `docker compose down -v` also deletes all data (fresh start).

---

### Pages, roles and orders

| Page | Who | Notes |
|---|---|---|
| `/` home + shop | everybody | catalogue visible without an account (`GET /v1/public/products`, read-only, rate limited); **ordering needs a logged-in customer** (`customer@market.test`) |
| `/console.html` dashboard | staff (admin, catalog_manager, analyst, logistics) | staff are redirected here after login; a customer opening it is sent back to `/` |

- Staff accounts cannot order from the shop. Shop orders are attributed to demo customer 1 (`SHOP_CUSTOMER_ID`).
- **No orders at startup.** `make demo` starts the traffic simulator (about 12 orders/min, Compose profile `demo`); `make demo-stop` stops it. The `make demo-*` scripts create their own orders.
- Product photos: run `./scripts/fetch_images.sh` once (free Unsplash photos into `ui/img/`); otherwise the shop shows the SVG icons.
- `make creds` prints every account and password plus these commands.
- To show it: open `/` logged out, add to cart, log in as customer, order, then log in as admin and see the order in *Commandes* of `/console.html`.

### Test scenarios (one per behaviour, run any of them alone)

| Command | What it simulates (FR) | PASS when (FR) |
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

Each scenario prints the **`curl` command it runs**, the HTTP answer, then `PASS`/`FAIL` with the observed value. Typical rate-limit output:

```
$ seq 1 60 | xargs -P 20 -I{} curl -s -o /dev/null -w '%{http_code}\n' -X POST http://localhost:8080/v1/auth/login ... | sort | uniq -c
   15 401      <- allowed through (wrong credentials)
   45 429      <- refused by nginx limit_req
PASS des requêtes sont refusées en 429 (obtenu : 45, minimum 1)
```
(The exact split varies with machine speed.)

## B. Check each part of the TP

The brief has 4 parts (volets). For each: what to do, and what you should see. If a check fails, copy `docker compose logs <service>` and send it to whoever helps you.

### Volet 1 — Storage (PostgreSQL + MongoDB)

| Check | How | Expected |
|---|---|---|
| One schema and one role per service | `docker compose exec postgres psql -U postgres -d market -c "\dn"` | schemas `auth`, `orders`, `inventory`, `payments`, `analytics` |
| Seed data | `docker compose exec postgres psql -U postgres -d market -c "select count(*) from orders.orders"` | 20 000 |
| No foreign key between services | `docker compose exec postgres psql -U postgres -d market -c "select conrelid::regclass, confrelid::regclass from pg_constraint where contype='f' and connamespace <> (select relnamespace from pg_class where oid=confrelid)"` | 0 rows |
| Catalogue in MongoDB | Console → *Catalogue* tab | 12 products |
| Partitioning | `make explain` | partitions pruned, query time drops after the index (about 0.8 ms → 0.09 ms in my local run; re-measure on your machine) |
| Backup and restore | `make restore-test` | every line ends with `OK` |

### Volet 2 — Data lake (MinIO + Delta + Spark)

| Check | How | Expected |
|---|---|---|
| 4 zones | MinIO console → buckets | `raw`, `staging`, `curated`, `consumption` (+ `quarantine`) |
| Quality checks | Console → *Logistique* → data catalogue and quality scores | rules with pass rates, some failures |
| Bad data is quarantined | MinIO → `quarantine` bucket | rejected rows (about 2% invalid click events) |
| Personal data protected | look at `staging` customers | email replaced by a salted hash |
| Time travel | `docker compose exec lakehouse-batch python -m jobs.demo_time_travel --incident` | shows an older version of a table and a restore |

### Volet 3 — API (FastAPI, gateway, JWT, monitoring, GraphQL)

| Check | How | Expected |
|---|---|---|
| Login works | open http://localhost:8080/console.html, log in as admin | 5 tabs visible |
| 401 without a token | `curl -i http://localhost:8080/v1/orders` | `401` |
| 403 with the wrong role | log in as `analyst`, try to edit a product | `403` |
| Token lasts 15 minutes | decode the token (jwt.io) | `exp` = `iat` + 900 s |
| Rate limit | send many login requests fast | `429` after a few |
| GraphQL | `/graphql` with `Authorization: Bearer <token>` | query `products` works |
| Monitoring | Grafana → "Market" and "Market — Kafka" | live graphs |
| Alert | `make demo-stock-down`, then Prometheus → Alerts | `ServiceDown` fires |
| Traces | Jaeger → service `orders-service` | one trace shows orders → inventory → payments |

Get a token from the terminal:
```bash
curl -s -X POST http://localhost:8080/v1/auth/login -H 'Content-Type: application/json' \
  -d '{"email":"admin@market.test","password":"<DEMO_USER_PASSWORD>"}'
```

### Volet 4 — Real time (Kafka + Spark Streaming)

| Check | How | Expected |
|---|---|---|
| Topics exist | `docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list` | `market.orders`, `market.stock`, `market.clickstream`, `market.alerts`, … |
| Stock-out alert | `make demo-stockout` | alert in *Logistique* within about a minute |
| Crash and recovery | `make demo-crash` | Spark restarts, no duplicates, no negative stock |
| Lag visible | Grafana → "Market — Kafka" | consumer lag, messages per second, outbox |
| Consistency at any time | `make check` | all `OK` |

**Everything starts with one command:** `docker compose up -d --build` (the `make` commands are shortcuts).

---

## C. Explain it (to present)

**The one-sentence version.** Market is an online shop's data platform: orders, stock and payments are stored safely, events flow in real time, a data lake keeps history for analysis, and the whole thing is secured and monitored.

**Volet 1 — Storage.** Two databases for two kinds of data.
- *PostgreSQL* holds orders, stock, payments: data that must stay correct (ACID). Money is stored in cents (integers) to avoid rounding errors. Each service has its own schema and its own database user, and no foreign key links two services, so each service can change alone. The `orders` table is split by month (partitioning): a query for one month only reads that month.
- *MongoDB* holds the catalogue: products have different attributes (a shirt has sizes, a phone has storage), so flexible documents fit better than fixed columns.
- ADR idea (CAP/BASE): orders and payments choose consistency (CP); the catalogue accepts slightly stale reads for availability.

**Volet 2 — Data lake.** A lake keeps raw history cheaply and refines it in steps.
- *Four zones:* raw (as received) → staging (cleaned, personal data hashed) → curated (valid, trusted) → consumption (ready for reports).
- *Delta Lake* adds database-like guarantees to files: atomic writes, and *time travel* (read or restore an older version after a mistake).
- *Quality rules* check each row; bad rows go to a quarantine bucket instead of polluting the data. A data catalogue lists every dataset, its owner and its quality score.

**Volet 3 — API.**
- *Six small services* (auth, orders, inventory, payments, catalog, dashboard). Only *Orders* calls the others.
- *Gateway (nginx):* the single entry point. It checks the JWT, limits request rates, and routes by `/v1/...`.
- *JWT:* a signed ticket proving who you are, valid 15 minutes. *Roles* (admin, catalog manager, analyst, logistics, service account) decide what you may do: no ticket → 401, wrong role → 403.
- *Saga:* an order touches stock and payment, which live in different services. Orders reserves stock, then asks payment. If payment is refused (over 200 €), Orders *compensates* by releasing the stock. An *Idempotency-Key* makes a retried request safe (no double order).
- *Resilience:* timeouts, retries, and a *circuit breaker*: if Stock keeps failing, Orders stops calling it for a while instead of piling up. A *bulkhead* limits how many calls run at once so one slow service cannot block everything.
- *GraphQL:* the catalogue can be queried by asking for exactly the fields needed. *Contract-first:* the API files (`contracts/`) are written first, and tests check the code respects them.
- *Observability:* Prometheus collects numbers, Grafana draws them, Jaeger shows the path of one request across services, logs carry a trace id, and alerts fire when a service is down or slow.

**Volet 4 — Real time.**
- *Kafka* is a message pipe. Services publish events (order created, stock changed) to topics.
- *Outbox pattern:* a service writes the event in its own database in the same transaction as the business change, and a relay sends it to Kafka. No event is lost if Kafka is briefly down.
- *Spark Structured Streaming* reads the topics and computes live figures in time windows. *Watermark* = how late an event may arrive before it is ignored. *Checkpoint* = Spark's saved position, so after a crash it resumes exactly where it stopped.
- *Exactly-once, honestly:* we get the effect of exactly-once by writing results idempotently (a replay overwrites the same row, alerts have a fixed key), not by magic in Kafka.
- *Stock-out alert:* from the rate of recent orders, Spark estimates minutes left before a product runs out and raises an alert.

**Security rule from the brief.** No password in the repository: secrets come from `.env`, which is not committed.

---

## D. 20-minute demo script

1. **(2 min)** Slides: architecture in one picture.
2. **(2 min) Login and roles.** Log in as `analyst`, try to edit a product → refused (403). Log in as `admin`.
3. **(3 min) Saga.** *Commandes* → "+ Commande valide": paid, stock goes down. "+ Commande refusée > 200 €": refused, stock released. Show the trace in Jaeger.
4. **(3 min) Failure.** `make demo-stock-down`: orders fail cleanly, the breaker opens, the alert fires in Grafana/Prometheus. Restart: back to normal.
5. **(3 min) Real time.** `make demo-stockout`: the alert appears in *Logistique*.
6. **(2 min) Crash.** `make demo-crash`: Spark restarts, `make check` still all OK.
7. **(2 min) Lake.** MinIO zones, quality scores, time travel command.
8. **(1 min) Database.** `make explain` before/after the index.
9. **(2 min)** Limits and what we would do next.

**Rehearse this once before the defense.** Start the stack at least 10 minutes before presenting.

---

## E. Questions the jury may ask

- **Why two databases?** Different data, different needs: strict correctness for money and stock, flexibility for the catalogue.
- **Why no foreign key between services?** Each service owns its data and can evolve alone. Links are logical (`order_id`) and checked by code.
- **What if payment fails after stock was reserved?** The saga compensates and releases the stock.
- **What if a request is sent twice?** The Idempotency-Key returns the first result instead of creating a second order.
- **What if Spark crashes?** It resumes from its checkpoint; results are written idempotently, so no duplicates.
- **What if Kafka is down?** Events wait in the outbox table and are sent when Kafka returns.
- **Is it really exactly-once?** Honest answer: at-least-once delivery plus idempotent writes gives the same visible result.
- **How are personal data protected?** Hashed with a salt in staging; secrets never in the repository; each service has its own database user with minimal rights.
- **What would you change for production?** Several Kafka brokers, managed databases, TLS, secrets in a vault, a real payment provider, autoscaling.

---

## F. Honest limits (say them before the jury does)

- The platform was written and tested piece by piece (70 automated tests on the logic), but the full Docker stack had **not been run end to end** when this guide was written. Run it once and rehearse.
- Numbers in the report (query times, 10 reservations out of 20) come from local runs: re-measure on your machine.
- The gateway does not export Prometheus metrics; the dashboard derives gateway traffic from the services and checks `/healthz`.
- Stock figures and orders in the demo are simulated data.

### Improvement points (say them as next steps)

**Scalability and availability**
- Microservices are stateless (identity in the JWT, data in the databases), so they can be replicated, but today each runs as a single instance: the design allows scaling, the demo does not use it yet. Next: several instances per service (Compose `--scale`), then Kubernetes with Deployments, health probes and an autoscaler (HPA) on CPU or latency.
- Services already talk to each other directly on the private Docker network by service name (Orders calls Stock and Payments without the gateway); only the gateway is published to the outside.
- Single points of failure: one PostgreSQL, one MongoDB, one Kafka broker, one gateway. Next: PostgreSQL replication with automatic failover, a MongoDB replica set, three Kafka brokers, several gateways behind a load balancer.
- One gateway serves the public, staff and technical clients (simulator, scripts). Next: split a public edge gateway (strict rate limits) from internal access.
- Caching and CDN: the public catalogue and the images are served by the platform itself. Next: CDN for images and the home page, a short HTTP cache on the catalogue (`proxy_cache`), Redis for hot reads.

**Security**
- No automated scanning yet. A first manual Bandit run on the code found no high-severity issue, 7 medium and 15 low findings still to review. Next: static analysis (Bandit), dependency audit (`pip-audit`) and secret detection (gitleaks) in CI.
- Docker images are not scanned. Next: Trivy in CI, images pinned by digest, replace the community MinIO image once an official source exists again.
- Secrets sit in plain text in the git-ignored `.env`, and `make creds` prints them (on purpose, for the demo). User passwords are hashed in the database. Next: Docker secrets or Vault, masked output by default, rotation.
- Containers: run as non-root, read-only filesystem, drop unneeded Linux capabilities.
- Encryption: everything is plain HTTP on localhost. Production: HTTPS on the gateway, mTLS between services, encryption at rest, MFA for staff, security headers (CSP) on the web pages.
