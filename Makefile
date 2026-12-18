.DEFAULT_GOAL := help
SOUT := soutenance demo explain scenarios test-auth test-roles demo-payment demo-kafka-down demo-stockout demo-crash
SOUT_RE := $(shell echo $(SOUT) | tr ' ' '|')
help:            ## liste toutes les commandes (celles de la soutenance en premier)
	@echo ""; echo "  ── Soutenance ──"
	@for t in $(SOUT); do grep -hE "^$$t:.*## " $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-18s %s\n", $$1, $$2}'; done
	@echo ""; echo "  ── Autres commandes ──"
	@grep -hE '^[a-zA-Z_-]+:.*## ' $(MAKEFILE_LIST) | grep -vE '^($(SOUT_RE)):' | awk -F':.*## ' '{printf "  %-18s %s\n", $$1, $$2}'
.PHONY: help init up down logs creds demo-stock-down test demo-stockout demo-payment demo-crash check restore-test test-joins explain demo-reset reset-all demo-kafka-down demo-saturation soutenance test-auth test-roles
init:            ## crée .env avec des secrets aléatoires (jamais versionné) ; fonctionne sur Mac et Linux
	@test -f .env && echo ".env existe déjà" || ( python3 scripts/make_env.py && echo ".env créé : mots de passe aléatoires, voir make creds" )
up: init         ## démarre toute la plateforme
	docker compose up -d --build
	@echo "Accueil/boutique : http://localhost:8080   Tableau de bord : http://localhost:8080/console.html  (admin@market.test / DEMO_USER_PASSWORD du .env)"
down:            ## arrête la plateforme (garde les données)
	docker compose down
logs:            ## suit les journaux de tous les conteneurs
	docker compose logs -f --tail=50
test:            ## tests unitaires + intégration + Spark (nécessite PostgreSQL local, voir README)
	python3 -m pytest services tests lakehouse -q
demo-stockout:   ## démo : un produit presque à zéro commandé en rafale (alerte de rupture dans Logistique)
	scripts/demo/01_stockout.sh
demo:            ## lance le simulateur de trafic (~12 commandes/min)
	@docker compose --profile demo rm -sf simulator >/dev/null 2>&1 || true   # supprime un ancien conteneur lié à un réseau disparu
	docker compose --profile demo up -d --build simulator
demo-stop:       ## arrête le simulateur (les commandes déjà créées restent)
	docker compose stop simulator
demo-reset:      ## remise à zéro légère : arrête le simulateur, rétablit le Paiement, relance les services arrêtés (données gardées)
	scripts/demo/00_reset.sh
reset-all:       ## remise à zéro COMPLÈTE : efface toutes les données et repart du seed (demande confirmation)
	scripts/demo/00_reset.sh full
demo-payment:    ## démo : Paiement lent et instable (disjoncteur, alerte Prometheus, état « dégradé »)
	scripts/demo/02_payment_degraded.sh
demo-crash:      ## démo : lance le trafic, tue Spark, Docker le relance, reprise au checkpoint (zéro perte, zéro doublon), puis arrête le trafic
	scripts/demo/03_spark_crash.sh
creds:           ## affiche tous les comptes et mots de passe (lus dans .env)
	@set -a; . ./.env; set +a; \
	echo "== Tableau de bord http://localhost:8080/console.html (mot de passe = DEMO_USER_PASSWORD) =="; \
	for u in admin catalog analyst logistics; do echo "  $$u@market.test   /   $$DEMO_USER_PASSWORD"; done; \
	echo "== Accueil + commande client http://localhost:8080 =="; \
	echo "  customer@market.test   /   $$DEMO_USER_PASSWORD"; \
	echo "== Grafana http://localhost:3000 =="; \
	echo "  admin   /   $$GRAFANA_PASSWORD"; \
	echo "== MinIO http://localhost:9001 =="; \
	echo "  $$MINIO_ROOT_USER   /   $$MINIO_ROOT_PASSWORD"; \
	echo "== Commandes =="; \
	echo "  Vide au démarrage. make demo = trafic automatique (~12/min), make demo-stop = arrêt."; \
	echo "  Scénarios (un par comportement) : make test-ratelimit | test-auth | test-roles | test-public | test-idempotency | test-saga | test-concurrency | test-shop ; tous : make scenarios ; santé + invariants : make check"; \
	echo "  Photos produits : ./scripts/fetch_images.sh (une seule fois, sinon icônes)."
demo-kafka-down: ## démo : panne de Kafka (les commandes continuent, événements gardés dans l'outbox, tout est publié au retour, zéro perte)
	scripts/demo/05_kafka_down.sh
demo-saturation: ## démo : entrepôt de Marseille rempli à 95 % -> alerte « entrepôt saturé » (stock remis ensuite)
	scripts/demo/06_saturation.sh
demo-stock-down: ## démo : panne du service Stock (échecs propres, disjoncteur, retour à la normale)
	scripts/demo/04_stock_down.sh
test-ratelimit:  ## scénario : limiteur de débit nginx (429 puis retour à la normale)
	scripts/demo/10_ratelimit.sh
test-auth:       ## scénario : sans jeton, jeton faux/falsifié/expiré, mauvais mot de passe, refresh
	scripts/demo/11_auth.sh
test-roles:      ## scénario : droits de chaque rôle (200/403)
	scripts/demo/12_roles.sh
test-public:     ## scénario : accueil public, commande refusée sans compte, usurpation d'en-têtes
	scripts/demo/13_public.sh
test-idempotency: ## scénario : même clé x5 = une seule commande
	scripts/demo/14_idempotency.sh
test-saga:       ## scénario : payée / paiement refusé (stock rendu) / stock insuffisant
	scripts/demo/15_saga.sh
test-concurrency: ## scénario : 20 commandes simultanées sur 5 unités
	scripts/demo/16_concurrency.sh
test-shop:       ## scénario : parcours client de bout en bout
	scripts/demo/17_shop.sh
scenarios:       ## lance les 8 scénarios l'un après l'autre + récapitulatif
	scripts/demo/run_all.sh
check:           ## santé des services + invariants de cohérence (0 clé étrangère entre services...)
	scripts/demo/check_consistency.sh
restore-test:    ## test de sauvegarde / restauration PostgreSQL
	scripts/restore_test.sh
soutenance:      ## parcours de soutenance : 6 étapes lancées une par une, avec explication avant chacune (Entrée / s = sauter / q = quitter)
	scripts/soutenance.sh
test-joins:      ## teste les jointures SQL (orphelins, montants, isolation entre services)
	scripts/test_joins.sh
explain:         ## EXPLAIN ANALYZE avant/après index (volet 1)
	scripts/explain_demo.sh
