# Defense slides — speaker notes
Online deck (opens in your Claude account): https://claude.ai/artifact/8k5ht4u1Pfgs87ejmFRTtf
Below: the text of each slide and what to say.

## Slide 1 — Market

**Say:** Ouverture (1 min). Présentez l’équipe et le plan : le problème, l’architecture, les quatre volets, une démo live d’environ 10 minutes, puis le bilan honnête.

## Slide 2 — Chaque chiffre à l’écran vient d’une vraie source

**Say:** Insistez sur le fil conducteur : la console est une vitrine de vraies données. Le simulateur passe des commandes et génère des clics pour que la démo vive sans intervention.

## Slide 3 — Une entrée, des rôles clairs (schéma d’architecture)
- nginx vérifie le jeton (401)
- Chaque service vérifie le rôle (403)
- Seul Commandes appelle les autres
- Événements : outbox puis Kafka
- Spark alimente alertes et lac

**Say:** Parcours en 2 minutes : navigateur, passerelle, services, bases. Puis le chemin des événements : outbox, Kafka, Spark, alertes et lac. Chaque volet est détaillé ensuite.

## Slide 4 — PostgreSQL pour l’argent, MongoDB pour le catalogue

**Say:** 3 minutes. Expliquez pourquoi deux technologies : le stock et le paiement exigent des transactions, le catalogue demande de la souplesse. Montrez le EXPLAIN avant/après (scripts/explain_demo.sh) si le temps le permet. Citez le test de concurrence : 20 réservations pour 10 unités, 10 réussissent.

## Slide 5 — Quatre zones, du brut à la consommation

**Say:** 3 minutes. Insistez : raw n’est jamais modifié, c’est la source de vérité. La pseudonymisation se fait dès staging. Le catalogue de données (25 jeux : propriétaire, lignage, version Delta, score qualité) est visible dans l’onglet Logistique.

## Slide 6 — Qualité en quarantaine, erreurs réversibles
- Règles par jeu : montant, statut, quantité, visiteur…
- Ligne invalide : conservée avec la règle violée
- Rapport et score visibles dans la console
- Écritures atomiques, MERGE
- Time travel : relire une version passée
- Incident simulé puis RESTORE

**Say:** 2 minutes puis démo en fin de soutenance. Annoncez la démo : on écrase la table daily_sales avec un job défectueux, on constate, puis RESTORE à la version saine (demo_time_travel --incident).

## Slide 7 — La saga répare quand un paiement échoue

**Say:** 2 minutes. Une commande touche trois services sans transaction commune. On choisit la cohérence éventuelle avec compensation. Montrez en démo une commande à 270 € : paiement refusé, stock rendu.

## Slide 8 — Deux barrières : 401 à la porte, 403 au service

**Say:** 2 minutes. nginx interroge le service Auth : jeton absent ou expiré, 401. Chaque service revérifie le rôle : 403. En démo, connectez-vous en analyst et tentez de modifier un produit. ADR-004.

## Slide 9 — Une panne reste locale et se voit tout de suite

**Say:** 2 minutes. Prévenez que la démo dégrade le service Paiement (1,5 s de latence, 70 % d’erreurs) : le disjoncteur Commandes vers Paiement s’ouvre, l’alerte apparaît, la console passe le service en dégradé.

## Slide 10 — De la commande à l’alerte en quelques dizaines de secondes

**Say:** 2 minutes puis démo. Lancez scripts/demo/01_stockout.sh : un produit est ramené à 12 unités et commandé en rafale. L’alerte apparaît dans Logistique après environ 30 secondes.

## Slide 11 — « Exactly-once » : rejouer ne change rien
- Checkpoint sur volume Docker
- Crash brutal (SIGKILL) puis reprise
- Contrôle : zéro doublon, zéro stock négatif

**Say:** 2 minutes. Soyez honnête : ce n’est pas un protocole transactionnel de bout en bout, c’est de l’idempotence. Démo : 03_spark_crash.sh tue Spark pendant le trafic, le retard Kafka monte, puis la reprise se fait au checkpoint, et check_consistency.sh affiche des OK.

## Slide 12 — Cinq pannes provoquées, une plateforme qui tient

**Say:** Répétez cette séquence sur la pile Docker complète avant le jour J et chronométrez. Gardez des captures d’écran en secours. Ordre : 1, 2, 3, 4, 5. Pensez à remettre le paiement en état normal avec « 02_payment_degraded.sh off ».

## Slide 13 — Ce qui est solide, ce qui reste à faire
- 70 tests : saga, concurrence, contrats, Spark, pipeline du lac
- Contrats écrits avant le code
- Secrets hors du dépôt (.env)
- Un seul nœud PostgreSQL et Kafka
- JWT symétrique, pas de révocation
- Pas de restauration à l’instant près (WAL)
- Pas de registre de schémas

**Say:** Citez au moins une limite sans qu’on vous la demande : cela rassure le jury. Annoncez aussi ce que vous feriez ensuite : réplication, clés asymétriques, registre de schémas, politique de rétention Delta.

## Slide 14 — Questions ?

**Say:** Laissez la console ouverte pendant les questions. Préparez les réponses sur : pourquoi une saga orchestrée, pourquoi pas Flink, comment l’exactly-once est obtenu, comment la pseudonymisation protège les clients.
