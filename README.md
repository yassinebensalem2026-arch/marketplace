# Market

Plateforme de données e-commerce de bout en bout, démarrée par un seul `docker compose up`.
Projet final du Mastère Spécialisé *Data & Generative AI Engineering*.

![Architecture](docs/architecture/architecture.png)

## 1. Le projet en bref

Market est une boutique en ligne fictive. Des clients commandent des produits, le stock est réservé, le paiement est contrôlé, la commande est livrée. Autour de ce parcours, la plateforme montre comment stocker, transporter, analyser et surveiller les données :

- chaque service garde **ses propres données** et n'écrit jamais chez un autre ;
- les services se parlent **en direct** (API) pour ce qui doit être immédiat, et par **événements** (Kafka) pour tout le reste ;
- un traitement **temps réel** détecte les ruptures de stock et les pannes de paiement ;
- un **data lake** garde l'historique, contrôle la qualité des données et protège les données personnelles ;
- tout est **observable** : métriques, tableaux de bord, traces, alertes.

Le projet couvre quatre volets :

| Volet | Ce qu'il contient |
|---|---|
| **1. Stockage** | PostgreSQL pour les données transactionnelles, MongoDB pour le catalogue produits |
| **2. Data lake** | MinIO et Delta Lake, cinq zones de données, jobs Spark, contrôles qualité |
| **3. API** | 6 microservices FastAPI, passerelle nginx, JWT et rôles, GraphQL, Prometheus, Grafana, Jaeger |
| **4. Temps réel** | Kafka et Spark Structured Streaming, alertes de rupture de stock |

## 2. Démarrer en 3 commandes

Prérequis : Docker (environ 6 Go de RAM libres) et `make`.

```bash
make init     # crée le fichier .env avec des secrets aléatoires (jamais versionné)
make up       # construit et démarre toute la plateforme (21 services Compose, 19 lancés par défaut)
make creds    # affiche les comptes et les mots de passe générés
```

- Le premier démarrage prend quelques minutes (les images Spark téléchargent leurs jars). Les premiers chiffres du lac apparaissent après environ 2 minutes.
- Sans `make` : `cp .env.example .env`, remplacer les valeurs `change-me-…`, puis `docker compose up -d --build`.
- Arrêter : `make down` (garde les données). Tout effacer et repartir du début : `make reset-all`.

La section 3 détaille ces étapes pour une personne qui découvre le projet.

| Interface | URL | À quoi elle sert |
|---|---|---|
| Boutique publique | http://localhost:8080 | catalogue sans compte, commande avec un compte client |
| Console du personnel | http://localhost:8080/console.html | commandes, catalogue, logistique, observabilité, accès par rôle |
| GraphQL | http://localhost:8080/graphql | lecture et gestion du catalogue (jeton exigé) |
| Grafana | http://localhost:3000 | tableaux « plateforme » et « Kafka » |
| Prometheus | http://localhost:9090 | métriques et règles d'alerte |
| Jaeger | http://localhost:16686 | traces d'une requête à travers les services |
| MinIO | http://localhost:9001 | contenu des zones du lac |

Les mots de passe se lisent avec `make creds`. Comptes de démonstration : `admin@market.test`, `catalog@market.test`, `analyst@market.test`, `logistics@market.test`, `customer@market.test`.

## 3. Guide pas à pas pour une personne qui reprend le projet

### 3.1 Ce qu'il faut sur la machine

| Élément | Détail |
|---|---|
| Docker | Docker Desktop (Mac, Windows) ou Docker Engine avec le plugin Compose v2 (`docker compose`, pas `docker-compose`) |
| Mémoire | au moins 6 Go de RAM libres alloués à Docker (Docker Desktop : Settings, Resources) |
| Disque | environ 10 Go libres pour les images et les volumes |
| `make` et `python3` | `make init` utilise `python3` pour générer les secrets. Sur Mac : `xcode-select --install` |
| Système | **testé sur Mac** (Apple Silicon, Docker Desktop). Linux et Windows n'ont pas été testés |
| Réseau | accès à Internet au premier lancement (images Docker, jars Spark) |

Ports utilisés sur la machine : **8080** (passerelle), **3000** (Grafana), **9090** (Prometheus), **9001** (console MinIO), **16686** (Jaeger), **5432** (PostgreSQL) et **27017** (MongoDB). Ces deux derniers ne sont ouverts que sur `127.0.0.1`. Si l'un est déjà pris, arrêter le programme concerné avant de lancer.

### 3.2 Premier lancement

1. Cloner le dépôt et se placer à la racine : `cd market`.
2. `make init` crée `.env` à partir de `.env.example`, avec des mots de passe aléatoires. Si `.env` existe déjà, il n'est pas écrasé. Le mot de passe des comptes de démonstration est volontairement lisible (`DEMO_USER_PASSWORD`) ; ne jamais réutiliser ces valeurs ailleurs.
3. `make up` construit les images puis démarre les conteneurs. Compter 5 à 15 minutes la première fois, quelques dizaines de secondes ensuite.
4. Attendre que tout soit prêt : `docker compose ps` doit montrer les services en `running` ou `healthy`. Les services d'initialisation (`kafka-init`, `minio-init`) se terminent seuls, c'est normal.
5. `make check` vérifie la santé des services et les invariants de cohérence. Il doit afficher `OK` partout.
6. `make creds` affiche les comptes. Ouvrir http://localhost:8080, puis se connecter en `admin@market.test` sur http://localhost:8080/console.html.

Au démarrage, la base contient déjà 200 clients, 4 entrepôts, 12 produits et 20 000 commandes d'historique. **Aucune nouvelle commande n'arrive toute seule** : il faut lancer `make demo` (simulateur) ou passer une commande depuis la boutique.

### 3.3 Le fichier `.env`

Il regroupe tous les secrets, un par usage : un mot de passe PostgreSQL par service (`PG_*_PASSWORD`), les mots de passe MongoDB, MinIO et Grafana, la clé de signature des jetons (`JWT_SECRET`), les secrets des comptes de service (`SVC_*_SECRET`) et le sel de pseudonymisation (`PII_SALT`). Deux réglages de démonstration sont aussi modifiables : `PAYMENT_LIMIT_CENTS` (plafond de paiement, 20 000 = 200 €) et `SIM_ORDERS_PER_MIN` (débit du simulateur). Après une modification : `docker compose up -d` pour recréer les services concernés.

**Ne jamais ajouter `.env` à git.** Il est dans `.gitignore`.

### 3.4 Que lancer, dans quel ordre

| Je veux… | Commande |
|---|---|
| vérifier que tout fonctionne | `make check` puis `make scenarios` (environ 2 minutes) |
| voir la plateforme vivre | `make demo` (trafic), puis ouvrir la console et Grafana ; `make demo-stop` pour arrêter |
| présenter le projet | `make soutenance` (6 étapes guidées) |
| tester une panne | une des commandes `make demo-…` de la section 5.4 |
| revenir à un état propre | `make demo-reset` ; `make reset-all` si les données elles-mêmes sont abîmées |
| tout arrêter | `make down` (garde les données) |

Les démos et scénarios sont indépendants : chacun remet la plateforme dans un état propre avant de commencer. Attention : `make demo-reset` ne supprime **ni les commandes ni les alertes déjà créées** ; seul `make reset-all` efface tout.

### 3.5 Outils facultatifs

- **Kafka UI** (profil `tools`) : `docker compose --profile tools up -d kafka-ui`, puis http://localhost:8081 pour parcourir les topics.
- **Simulateur** (profil `demo`) : lancé par `make demo`, arrêté par `make demo-stop`.
- **Photos des produits** : `./scripts/fetch_images.sh` télécharge 12 photos libres. Sans elles, la boutique affiche des icônes.

### 3.6 Lancer les tests automatiques

Les 77 tests ne tournent pas dans Docker : ils ont besoin de Python 3.12, de Java 17 (pour Spark en local) et d'un PostgreSQL local.

```bash
pip install -e libs/market_common pytest pytest-asyncio mongomock httpx pyyaml jsonschema
for s in auth inventory payments catalog orders dashboard; do pip install -r services/$s/requirements.txt; done
pip install -r lakehouse/requirements.txt
PGHOST=127.0.0.1 PGUSER=postgres PGPASSWORD=postgres ./scripts/init_test_db.sh   # prépare la base de test
make test
```

La base de test est recréée à chaque exécution de `init_test_db.sh`. Le même enchaînement tourne dans la CI GitHub (`.github/workflows/ci.yml`) à chaque push.

### 3.7 Où modifier quoi

| Pour changer… | Aller dans |
|---|---|
| une règle métier d'un service | `services/<service>/` |
| le schéma PostgreSQL ou les données de départ | `data/postgres/init/` (01 rôles, 02 schéma, 03 seed) puis `make reset-all` |
| le catalogue de départ | `data/mongo/` |
| les alertes temps réel | `lakehouse/jobs/` (job de streaming) |
| les seuils d'alerte Prometheus, les tableaux Grafana | `observability/` |
| les limites de débit | `gateway/` (configuration nginx) |
| la console web | `ui/console.html` (monté tel quel dans nginx : recharger la page suffit) |
| un contrat d'API ou d'événement | `contracts/` |

## 4. Comment ça marche

### 4.1 Les services

| Service | Rôle | Données |
|---|---|---|
| `auth-service` | connexion, jetons JWT, utilisateurs et rôles | PostgreSQL, schéma `auth` |
| `catalog-service` | catalogue produits, exposé en GraphQL | MongoDB |
| `inventory-service` | stock par entrepôt, réservations | PostgreSQL, schéma `inventory` |
| `orders-service` | commandes, saga, livraisons | PostgreSQL, schéma `orders` |
| `payments-service` | paiement (refuse tout montant supérieur à 200 €) | PostgreSQL, schéma `payments` |
| `dashboard-service` | chiffres du tableau de bord et alertes | PostgreSQL, schéma `analytics` |
| `gateway` (nginx) | point d'entrée unique, vérification du jeton, limiteur de débit | n/a |
| `spark-streaming` | lit Kafka en continu, calcule les alertes, écrit dans le lac | MinIO |
| `lakehouse-batch` | toutes les 2 minutes, fait passer les données de zone en zone | MinIO |

### 4.2 Le parcours d'une commande (saga)

1. Le client envoie `POST /v1/orders` à la passerelle, avec une clé d'idempotence.
2. La passerelle vérifie le jeton (401 sinon) et transmet à `orders-service`, qui revérifie le rôle (403 sinon).
3. `orders-service` lit les produits et les prix dans le catalogue, puis demande à `inventory-service` de **réserver** le stock.
4. Il appelle `payments-service`. Si le paiement est refusé (par exemple au-dessus de 200 €), la commande passe en `payment_failed` et le stock réservé est **rendu** : c'est la compensation de la saga.
5. Si tout réussit, la commande passe de `pending` à `paid`, puis `preparing`, puis `delivered`.
6. Dans la même transaction que la commande, un événement est écrit dans une table **outbox** ; un relais le publie ensuite sur Kafka. Si Kafka est en panne, la commande est quand même acceptée et l'événement attend dans l'outbox.

Rejouer la même demande avec la même clé d'idempotence ne crée jamais une deuxième commande. Si le service Stock ou Paiement tombe, un **disjoncteur** coupe les appels et la commande échoue proprement au lieu de bloquer.

### 4.3 Les données

- **Un seul PostgreSQL `market`, un schéma et un rôle par service.** Chaque rôle ne voit que son schéma. Il n'y a aucune clé étrangère entre services : les liens sont logiques, et `make test-joins` vérifie qu'aucune ligne n'est orpheline.
- **Les prix sont stockés en centimes** (entiers), jamais en décimaux.
- **Les commandes sont partitionnées par mois** et indexées par client et par date : `EXPLAIN ANALYZE` passe de 2,44 ms à 0,12 ms sur 20 034 commandes.
- **MongoDB** garde le catalogue : chaque catégorie de produit peut avoir ses propres attributs, avec un index de texte en français. Un produit déjà commandé est **archivé**, jamais supprimé.
- **Jeu de données** : 200 clients, 4 entrepôts, 12 produits en stock dans chaque entrepôt, 20 000 commandes sur 90 jours.

### 4.4 Kafka et le temps réel

| Topic | Écrit par | Contenu |
|---|---|---|
| `market.orders` | orders-service | commandes créées et changements de statut |
| `market.deliveries` | orders-service | livraisons |
| `market.stock` | inventory-service | mouvements de stock |
| `market.clickstream` | simulateur | pages vues, ajouts au panier |
| `market.alerts` | Spark | alertes calculées |

Spark Structured Streaming lit ces flux avec un watermark de 2 minutes et produit trois alertes :

- **Rupture de stock imminente** : le stock durera 10 minutes ou moins à la vitesse de vente actuelle (critique à 5 minutes).
- **Entrepôt saturé** : remplissage au-dessus de 90 %.
- **Pic d'échecs de paiement** : au moins 3 échecs et 30 % des paiements sur 1 minute.

Chaque alerte a une clé de déduplication de 5 minutes pour ne pas être répétée. Elles s'affichent dans l'onglet Logistique de la console.

### 4.5 Le data lake

Les données circulent par zones, dans MinIO, au format Delta Lake :

| Zone | Contenu |
|---|---|
| `raw` | copie brute des tables et des événements Kafka |
| `staging` | données nettoyées et typées |
| `curated` | données validées et agrégées |
| `quarantine` | lignes rejetées par les contrôles qualité, avec la règle enfreinte |
| `consumption` | tables prêtes pour l'analyse |

Le catalogue de données (`analytics.dataset_catalog`) indique pour chaque jeu son propriétaire, sa zone, son score de qualité et son lignage. Les clients sont **pseudonymisés** (SHA-256 avec sel) avant d'arriver dans le lac, et un rôle de lecture dédié n'accède qu'aux schémas `orders` et `inventory`. Delta permet aussi le retour arrière : `docker compose exec lakehouse-batch python -m jobs.demo_time_travel --incident`.

### 4.6 Sécurité

- **Aucun mot de passe dans le dépôt.** Tout vient de `.env`, ignoré par git. `.env.example` ne contient que des valeurs factices.
- Jeton JWT valable **15 minutes**, avec renouvellement. Six rôles : `admin`, `catalog_manager`, `analyst`, `logistics`, `customer`, `service_account` (jeton technique entre services).
- Défense en profondeur : la passerelle valide le jeton (**401**), chaque service revérifie le rôle (**403**).
- Limiteur de débit nginx : 5 requêtes par seconde sur la connexion, 100 sur l'API (réponse **429** au-delà).

## 5. Référence de toutes les commandes `make`

Toutes se lancent à la racine du projet. `make help` en affiche la liste. « Modifie les données » indique si la commande crée ou change des données dans la plateforme.

### 5.1 Démarrer, arrêter, surveiller

| Commande | Ce qu'elle fait | Modifie les données |
|---|---|---|
| `make init` | crée `.env` depuis `.env.example` avec des mots de passe aléatoires. Ne fait rien si `.env` existe déjà | non |
| `make up` | lance `make init`, puis `docker compose up -d --build` : construit les images et démarre tous les services | crée les volumes au premier lancement |
| `make down` | arrête et supprime les conteneurs, **garde** les volumes (donc les données) | non |
| `make logs` | affiche en continu les journaux de tous les conteneurs (Ctrl+C pour quitter) | non |
| `make creds` | affiche tous les comptes et mots de passe lus dans `.env`, et un rappel des commandes | non |

### 5.2 Vérifier que tout va bien

| Commande | Ce qu'elle fait | Modifie les données |
|---|---|---|
| `make check` | affiche chaque requête puis son résultat : invariants SQL (pas d'alerte en double, pas de stock négatif, pas de commande restée `pending` plus de 2 minutes, un seul paiement par commande, outbox vidée, aucune clé étrangère entre services) et santé (passerelle, accueil, catalogue, 401 sans jeton, tableau de bord, Prometheus, Grafana). Se termine par `tout est OK` ou signale les `KO` | non |
| `make test-joins` | 20 contrôles SQL : lignes orphelines, jointures logiques entre services qui doivent renvoyer 0 ligne, jointures qui doivent renvoyer des lignes, isolation des rôles PostgreSQL (un service ne peut pas lire le schéma d'un autre) | non |
| `make explain` | exécute la même requête sans puis avec l'index, avec `EXPLAIN ANALYZE`, et montre les partitions mensuelles | non |
| `make restore-test` | sauvegarde PostgreSQL et MongoDB, les restaure dans des bases séparées (`market_restore`), puis compare les volumes de lignes | crée des bases de test, ne touche pas aux vraies |
| `make test` | les 77 tests automatiques (hors Docker, voir 3.6) | non |

### 5.3 Les 8 scénarios d'API

Chacun affiche la commande `curl` exécutée, la réponse, puis `PASS` ou `FAIL`. Ils passent par la passerelle comme un vrai client.

| Commande | Ce qu'elle simule | `PASS` si |
|---|---|---|
| `make test-ratelimit` | 30 tentatives de connexion très rapides, puis une pause, puis 300 appels rapides à la vitrine | des réponses 429 apparaissent, et tout redevient 200 après la pause |
| `make test-auth` | sans jeton, jeton inventé, falsifié, expiré, mauvais mot de passe, renouvellement | 401 partout ; jeton valable 900 s ; un jeton de renouvellement n'ouvre pas l'API |
| `make test-roles` | client, analyste, logistique, catalogue et admin face aux routes sensibles | 200 sur les routes permises, 403 sur les autres |
| `make test-public` | accueil sans compte, commande sans compte, en-têtes de rôle usurpés | catalogue public en 200, tout le reste en 401 |
| `make test-idempotency` | la même commande envoyée 5 fois avec la même clé | une seule commande (201 puis 200 avec le même numéro) |
| `make test-saga` | commande payée, commande à 298 € (paiement refusé), commande au-delà du stock | `paid` ; `payment_failed` avec stock rendu ; erreur 409 |
| `make test-concurrency` | 20 clients commandent en même temps un produit de test à 5 unités | exactement 5 commandes acceptées, stock final 0, jamais négatif |
| `make test-shop` | visiteur, connexion client, commande, « Mes commandes », vue admin | la commande est dans la liste du client et visible côté admin |
| `make scenarios` | lance les 8 scénarios l'un après l'autre (pause de 3 s entre chaque), puis un récapitulatif (environ 2 minutes) | tous en `PASS` |

Ces scénarios créent de vraies commandes (et un produit de test pour la concurrence). Elles restent dans la base.

### 5.4 Démonstrations de pannes

Chaque démo se remet dans un état propre avant de commencer, remet la plateforme en état à la fin, et ne dépend d'aucune autre.

| Commande | Ce qu'elle fait | Ce qu'on doit observer |
|---|---|---|
| `make demo-payment` | rend le service Paiement lent et instable, puis le rétablit | le disjoncteur s'ouvre, l'alerte Prometheus se déclenche, l'état passe à « dégradé » dans la console et Grafana, puis retour à la normale |
| `make demo-stock-down` | arrête le service Stock, tente des commandes, le relance | les commandes échouent proprement (pas de blocage), le disjoncteur Commandes vers Stock s'ouvre, l'alerte `ServiceDown` se déclenche, tout revient au redémarrage |
| `make demo-kafka-down` | arrête Kafka, passe des commandes, relance Kafka | les commandes sont quand même acceptées (201), les événements attendent dans la table outbox, puis tous sont publiés au retour : zéro perte |
| `make demo-crash` | lance le trafic, tue brutalement le job Spark, passe 30 commandes pendant la panne, laisse Docker relancer Spark, attend 60 s | le retard (« lag ») monte dans Grafana puis retombe ; le script vérifie zéro perte et zéro doublon ; le trafic est arrêté à la fin |
| `make demo-saturation` | remplit l'entrepôt de Marseille à 95 %, puis remet le stock | l'alerte « entrepôt saturé » apparaît dans l'onglet Logistique |
| `make demo-stockout` | ramène un produit à 12 unités, le commande en rafale, attend l'alerte (jusqu'à 150 s), puis remet le stock | l'alerte « rupture imminente » apparaît dans Logistique et sur le topic `market.alerts` |

### 5.5 Trafic, remise à zéro, soutenance

| Commande | Ce qu'elle fait | Modifie les données |
|---|---|---|
| `make demo` | démarre le simulateur de trafic : environ 12 commandes par minute, plus des pages vues. C'est ce qui fait « vivre » les tableaux de bord | **oui**, crée des commandes en continu |
| `make demo-stop` | arrête le simulateur. Les commandes déjà créées restent | non |
| `make demo-reset` | remise à zéro légère : arrête le simulateur, remet le Paiement à latence 0 et erreurs 0, relance les services arrêtés par une démo. **Ne supprime ni les commandes ni les alertes** | non |
| `make reset-all` | remise à zéro **complète** : supprime tous les volumes (commandes, stock, alertes, lac, Kafka) et repart des données de départ. Demande de taper `OUI`. Garde `.env`. Prévoir environ 1 minute pour que tout soit `healthy` | **oui**, efface tout |
| `make soutenance` | parcours guidé en 6 étapes (index, 8 scénarios d'API, paiement dégradé, panne Kafka, rupture de stock, crash Spark). Avant chaque étape, une explication ; `Entrée` lance, `s` saute, `q` quitte. Récapitulatif à la fin. Chaque étape repart d'un état propre | oui, via les démos |

Autres scripts utiles : `scripts/fetch_images.sh` (photos des produits, à lancer une fois) et `scripts/backup.sh` (sauvegarde manuelle de PostgreSQL et MongoDB dans `backups/`).

## 6. Démonstration

Pour présenter le projet : `make soutenance` (parcours guidé), ou `make demo` puis la console et Grafana. Les 8 scénarios et les 6 pannes sont décrits dans la section 5. Le déroulé complet d'une démonstration de 20 minutes, avec les comptes à utiliser, est dans [`docs/DEMO.md`](docs/DEMO.md).

## 7. Résultats mesurés

- Index sur les commandes d'un client : 2,44 ms avant, 0,12 ms après.
- Sauvegarde et restauration PostgreSQL vérifiées (`make restore-test`) : commandes, lignes, stock, paiements et catalogue retrouvés à l'identique.
- Limiteur de débit : sur 600 appels rapides, 214 réponses 200 et 386 réponses 429.
- Concurrence : 20 commandes simultanées pour 5 unités donnent exactement 5 commandes acceptées, jamais de stock négatif.
- 77 tests automatiques.

## 8. Documentation

- [Dossier technique (PDF)](docs/Dossier_technique_Market.pdf) : architecture, choix justifiés, mesures, ADR en annexe. Version Word : [`docs/Dossier_technique_Market.docx`](docs/Dossier_technique_Market.docx).
- [Guide d'équipe](docs/GUIDE.md) · [Notes de soutenance](docs/Soutenance_notes.md) · [Guide de démonstration](docs/DEMO.md)
- Contrats d'API et d'événements : [`contracts/`](contracts/) (OpenAPI, GraphQL, événements Kafka).

## 9. Organisation du dépôt

```
services/        microservices FastAPI (auth, catalog, inventory, orders, payments, dashboard)
libs/            code partagé (market_common)
contracts/       OpenAPI, GraphQL, schémas d'événements
data/            initialisation PostgreSQL et MongoDB
lakehouse/       jobs Spark (streaming et batch) et leurs tests
gateway/         passerelle nginx
observability/   Prometheus et Grafana
simulator/       générateur de trafic
ui/              console web et boutique
scripts/         démos, scénarios de test, sauvegarde
tests/           tests d'intégration
docs/            dossier technique, ADR, schémas
```

## 10. En cas de problème

| Symptôme | Cause probable et remède |
|---|---|
| `make up` échoue au téléchargement d'une image | pas d'accès Internet ou limite du registre : relancer plus tard ; vérifier le réseau |
| Un conteneur redémarre en boucle | `docker compose logs <service>` ; souvent un manque de mémoire : augmenter la RAM de Docker à 6 Go ou plus |
| `port is already allocated` | un autre programme utilise 8080, 3000, 9090, 9001, 16686, 5432 ou 27017 : l'arrêter, ou changer le port dans `docker-compose.yml` |
| Le tableau du lac (Logistique) est vide | attendre environ 2 minutes après `make up` ; le job batch tourne toutes les 2 minutes |
| Le tableau de bord n'affiche pas de trafic | lancer `make demo`, aucune commande n'arrive sans cela |
| Connexion refusée (401) | `make creds` pour relire le mot de passe ; il vient du `.env` actuel |
| La console ne reflète pas une modification de `ui/` | recharger la page sans cache (Cmd+Maj+R) |
| Une alerte `KafkaTopicSilent` apparaît | normal quand aucun trafic n'arrive : le flux est simplement au repos |
| Les données semblent incohérentes après plusieurs démos | `make reset-all` (réponse `OUI` demandée) |
| `make test` échoue sur la connexion PostgreSQL | lancer d'abord `scripts/init_test_db.sh` et vérifier `PGHOST`, `PGUSER`, `PGPASSWORD` |
| `make test` échoue sur Spark | vérifier `java -version` : Java 17 requis |
| Après changement du `.env`, rien ne change | `docker compose up -d` pour recréer les services ; après changement d'un mot de passe PostgreSQL ou MongoDB, `make reset-all` (les volumes gardent l'ancien) |

## 11. Limites connues

HTTP en clair entre services (réseau Docker interne), un seul broker Kafka, pas de registre de schémas, jeton non révocable avant son expiration. La latence événement → écran n'est pas chiffrée. Voir la section 13 du dossier technique.
