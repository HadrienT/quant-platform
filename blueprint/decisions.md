# Décisions d'architecture

Chaque décision : ce qui est retenu, pourquoi, et **ce qui est écarté**. Une
décision qui change devient une nouvelle entrée qui la remplace ; on ne réécrit
pas l'historique.

Numérotation locale (ADR-001…). La correspondance avec les décisions D1–D9 du lot
18 de `quant-modeling` est indiquée entre parenthèses.

---

## ADR-001 — Kafka, malgré le volume (D1)

**Décision.** Le bus d'événements est **Apache Kafka 4.x** (image officielle
`apache/kafka`, mode KRaft, version épinglée au lot 01).

**Pourquoi.** À ce volume (quelques événements par seconde au pire), Postgres
seul suffirait, et ce serait plus simple. Kafka est un **choix d'apprentissage**
assumé. Il apporte pourtant des propriétés réelles : découplage temporel (une
panne de la base d'audit ne ralentit pas un pricing), journal **rejouable**,
plusieurs consommateurs indépendants sur un même flux, ordre par clé, et c'est un
standard des desks.

**Écarté.**
- *Postgres seul* (`LISTEN/NOTIFY`, table de file) : suffisant en volume, mais on
  n'y apprend ni le journal rejouable, ni les groupes, ni l'évolution de schéma.
- *Redpanda* : compatible Kafka, plus léger, mais licence BSL, et l'objectif est
  d'apprendre Kafka lui-même.
- *RabbitMQ / NATS* : bons courtiers de messages, mais pas un journal rejouable
  au même sens.

---

## ADR-002 — Deux dépôts, un contrat (D2)

**Décision.** L'infrastructure vit dans ce dépôt ; le code producteur et les
schémas de payload restent dans `quant-modeling`. Le contrat
([`../docs/contract.md`](../docs/contract.md)) est canonique ici.

**Pourquoi.** Le front et l'API changent ensemble (le monorepo leur convient : la
CI `api-contract` protège leur contrat). Kafka, Loki ou Grafana ne changent pas
avec une PR de pricing, et servent d'autres projets. Le motif existe déjà :
`data-ingest` est un dépôt séparé raccordé par le réseau `dataplatform`.

**Écarté.**
- *Tout dans `quant-modeling`* : la plateforme aurait le cycle de vie du pricing
  et ne serait plus partageable.
- *Dans `data-ingest`* : c'est une plateforme d'ingestion, pas d'observabilité ; ce
  couplage est précisément celui qu'on évite avec la base d'audit (ADR-003).

**Coût assumé.** Deux CI, deux `git pull` sur le serveur, deux PR coordonnées
pour un changement de contrat. Acceptable : le contrat évolue rarement.

---

## ADR-003 — Postgres d'audit dédié (D3)

**Décision.** Un conteneur Postgres `qm-audit`, base `qm_audit`, séparé du
Postgres de `data-ingest`.

**Pourquoi.** Un desk sépare la source de vérité des données de marché de la piste
d'audit : la panne ou la migration de l'une ne doit pas toucher l'autre. Et la
base de marché est en lecture seule pour l'API par principe.

**Écarté.** *Un schéma dans la base de `data-ingest`* : domaines de panne
partagés, mélange de deux responsabilités.

---

## ADR-004 — Événements métier dans Kafka, télémétrie par OpenTelemetry (D4)

**Décision.** Kafka porte les événements dont on doit répondre. Métriques, logs et
traces passent par l'OTel Collector vers Prometheus, Loki et Tempo.

**Pourquoi.** La télémétrie tolère de perdre un échantillon ; la piste d'audit
non. Router la télémétrie par Kafka ajouterait une dépendance dure à un chemin
qui doit rester léger. Les deux chemins partagent `request_id` / `trace_id` pour
passer d'une ligne d'audit à sa trace.

**Écarté.** *Tout dans Kafka* : pratique à très grande échelle, disproportionné ici.

---

## ADR-005 — Au moins une fois + puits idempotent (D5)

**Décision.** Livraison *at-least-once*, `event_id` comme clé d'idempotence du
puits, commit des offsets après le commit de la base. Pas de transactions Kafka.

**Pourquoi.** Après un plantage entre le commit de la base et celui de l'offset,
le lot est relu ; l'insertion idempotente évite tout doublon. *At-least-once +
puits idempotent = exactly-once en effet*, plus simple et plus robuste que les
transactions de bout en bout, et c'est le plus courant en pratique.

**Écarté.** *Exactly-once transactionnel Kafka* : plus complexe, inutile ici.

---

## ADR-006 — Perte bornée assumée côté producteur (D6)

**Décision.** Un plantage de l'API entre la fin d'une requête et l'acquittement
de Kafka (au plus `linger.ms` = 20 ms) peut perdre des événements. Le spool local
couvre les erreurs de livraison et l'indisponibilité du broker, pas le plantage
du processus.

**Pourquoi.** Un pricing n'écrit rien : l'événement ne fait pas partie d'une
transaction métier.

**Écarté.** *Transactional outbox* (écrire l'événement en base locale dans la même
transaction que l'effet métier, puis le relayer) : bonne réponse quand
l'événement accompagne une écriture métier. **À revoir si un jour l'API écrit des
positions.**

---

## ADR-007 — JSON Schema d'abord, Avro + registre ensuite (D7)

**Décision.** Avant le lot 05, les payloads sont décrits par des JSON Schema dans
le dépôt producteur et validés par ses tests ; le sink stocke le payload en
`jsonb` sans l'interpréter. Le lot 05 introduit Avro et Apicurio Registry.

**Pourquoi.** Le contrat existe dès le début ; sa professionnalisation attend que
le reste tienne.

---

## ADR-008 — Un seul broker, sans haute disponibilité (D8)

**Décision.** Un broker KRaft, facteur de réplication 1.

**Pourquoi.** Trois brokers coûteraient ~3 Go de plus pour un besoin de
disponibilité qui n'existe pas encore. La production réelle est 3 brokers,
RF = 3, `min.insync.replicas=2` ; ce comportement s'apprend par l'exercice du lot
06, à la demande.

---

## ADR-009 — IP hachée à l'émission (D9)

**Décision.** Le producteur émet `HMAC-SHA256(secret, ip)`. L'IP en clair ne vit
que dans les logs d'accès de Loki, rétention 30 jours.

**Pourquoi.** La prod est publique : l'IP est une donnée personnelle. « En clair
30 jours puis haché » supposerait de modifier des lignes, ce qui contredit
l'append-only ; hacher à l'émission règle les deux exigences d'un coup, tout en
gardant la détection de rafales (même IP, même hachage).

---

## ADR-010 — Apache Kafka via image officielle plutôt que Confluent

**Décision.** Image `apache/kafka`, client `confluent-kafka` (librdkafka, licence
Apache 2.0). Console : **AKHQ** (Apache 2.0).

**Écarté.** *Confluent Platform* (licence communautaire, plus lourd) ; *Redpanda
Console* (BSL) ; *Kafka UI* (moins suivi).

---

## ADR-011 — Base d'audit : décisions d'implémentation du lot 02

**Décisions.**

1. **`ON CONFLICT DO NOTHING` sans cible.** Le contrat (§4) disait
   `ON CONFLICT (event_id, occurred_at) DO NOTHING`. Mesuré sur Postgres 17 : la
   forme *avec cible* exige en plus le privilège `SELECT` (pour inférer l'index),
   ce qui violerait « `audit_writer` : `INSERT` seulement ». Sans cible, `INSERT`
   suffit, et comme la clé primaire est la seule contrainte d'unicité, l'effet est
   identique. Le contrat §4 est mis à jour.
2. **Superuser d'amorçage `qm_admin`, distinct des trois rôles du contrat.**
   L'image Postgres exige un superuser au premier démarrage ; s'il s'appelait
   `audit_owner`, le rôle « migrations uniquement » contournerait tous les
   privilèges. `qm_admin` n'est joignable que par la socket locale du conteneur
   (`pg_hba` le rejette en TCP) ; les trois rôles du contrat ne sont **pas**
   superuser. Coût : un secret de plus (`AUDIT_DB_ADMIN_PASSWORD`).
3. **Déclencheur d'immuabilité.** En plus de l'absence de privilège, un déclencheur
   `BEFORE UPDATE OR DELETE` refuse la modification **même au propriétaire et à un
   superuser** (« même juste une fois » est interdit par `CLAUDE.md`). `TRUNCATE`
   n'est volontairement pas bloqué : c'est ce qui permet l'exercice de
   reconstruction depuis Kafka. Détacher/supprimer une partition n'est pas non plus
   bloqué : c'est la rétention.
4. **Partitions passées créées à l'avance** (`ensure_partitions(3, 3)`). Postgres
   refuse de créer une partition dont la plage contient déjà des lignes de la
   partition `DEFAULT` ; or une reconstruction depuis Kafka (jusqu'à 90 jours)
   réinjecte des événements des mois passés. Sans leurs partitions, ils
   atterriraient dans `DEFAULT` et bloqueraient leur création. Si le cas se produit
   malgré tout, la maintenance **avertit** (elle n'échoue pas) et
   `v_default_partition_events` montre les événements concernés.
5. **Rétention unique de 12 mois — écart assumé avec le lot 02.** Le lot demande
   12 mois pour les valorisations **et** 90 jours pour `http.access`. Or la
   rétention se fait par **partition mensuelle**, qui mélange tous les types : on
   ne peut pas retirer les `http.access` d'un mois sans `DELETE` ligne à ligne
   (interdit). Deux issues, **à trancher par le mainteneur** : (a) garder le
   compromis actuel (tout 12 mois ; `http.access` est peu volumineux ici, et Kafka
   ne le garde que 14 jours) ; (b) une table séparée `audit.http_access`, partitionnée
   elle aussi, avec sa propre rétention — c'est une modification du contrat (§3).
6. **Champs de payload lus par les vues et le contrôle qualité — hypothèses à
   confirmer par `quant-modeling`** (les payloads appartiennent au producteur, et son
   lot 18a n'est pas livré) :

   | Événement | Champs lus |
   |---|---|
   | `data.fallback` | `payload.kind` |
   | `pricing.valuation` | `payload.product`, `payload.engine.name`, `payload.model.name`, `payload.timing.duration_ms`, `payload.market_inputs[].status` (`observed`/`stale`/`proxied`/`default`) |
   | `auth.login_failed`, `auth.rate_limited` | `payload.ip_hash` (HMAC-SHA256 de l'IP) |
   | `http.access` | `payload.route`, `payload.status_code` (corrigé, ADR-016 §3) |

   Un champ absent ne casse rien (les vues renvoient `NULL` ou ignorent la ligne),
   mais l'écart doit être levé par une issue croisée dans `quant-modeling`.

**Écarté.** *Créer les partitions à la demande depuis le sink* : donnerait le droit
de DDL à `audit_writer`, ce qui ruine l'INSERT seul. *Superuser = `audit_owner`* :
voir 2.

---

## ADR-012 — Télémétrie : exporteur Kafka, agent de logs, noms de métriques

**Décisions.**

1. **`kafka-exporter` (danielqsj, Apache 2.0) plutôt que JMX.** Il lit le retard par
   groupe et le débit par topic à travers l'API du broker : aucun agent JVM à ajouter
   à Kafka (donc pas de mémoire ni de port JMX en plus dans le conteneur plafonné à
   1 Go). JMX donnerait des métriques internes du broker (temps de requête, etc.) qui
   n'ont pas d'intérêt à ce volume. Le lot 06 pourra en ajouter pour la grappe.
2. **Un seul agent de logs : le Collector OTel (`filelog`), pas Grafana Alloy.** Le
   Collector est déjà là pour OTLP ; Alloy aurait été un second agent pour le même
   travail. Le nom du service vient du libellé Compose
   `com.docker.compose.service`, copié dans chaque ligne par
   `logging.options.labels` (ancre `x-logging` du compose). **Un projet qui rejoint la
   plateforme (l'API de `quant-modeling`) met la même option** ; sans elle, ses lignes
   arrivent sans `service_name`. Le Collector n'a pas accès à `docker.sock` : il lit en
   lecture seule `/var/lib/docker/containers`, ce qui l'oblige à tourner en **root** (les
   journaux Docker ne sont lisibles que par root) — compromis assumé, borné par le montage
   en lecture seule et le plafond de 128 Mo.
3. **Les logs entrent par OTLP dans Loki** (`otlphttp` vers `/otlp`), qui ne met en
   index qu'un petit ensemble d'attributs de ressource (dont `service.name`) ; tout le
   reste est de la *structured metadata*, donc jamais des étiquettes à forte
   cardinalité. Un `trace_id` dans une ligne de log JSON devient un lien vers Tempo.
4. **Garde-fou de cardinalité dans le Collector** : `request_id`, `username`, `ticker`,
   `ip`, `ip_hash`… sont **supprimés** des points de métriques avant Prometheus, quoi
   qu'envoie l'application. `scripts/check_labels.sh` vérifie Prometheus et Loki, et
   `scripts/telemetry_e2e.sh` prouve la suppression avec une métrique de test.
5. **Noms de métriques de l'API — hypothèse à confirmer par `quant-modeling`.** Le
   contrat de métriques du lot 03 ne liste que les `qm_*`. Le tableau de bord *API*
   suppose en plus les métriques HTTP de la convention sémantique OpenTelemetry stable :
   `http_server_request_duration_seconds` avec `http_route` (route **normalisée**) et
   `http_response_status_code`. Si l'auto-instrumentation FastAPI utilisée émet
   d'autres noms, on ajuste le JSON du tableau de bord, pas l'API.
6. **Rétentions** : Prometheus 15 j, Loki 30 j (l'IP en clair des logs d'accès y vit,
   ADR-009), Tempo 72 h.

**Écarté.** *Grafana Alloy* (second agent) ; *JMX exporter* (voir 1) ; *Promtail*
(en fin de vie, remplacé par Alloy).

---

## ADR-013 — Qualité des données et alertes : décisions du lot 04

**Décisions.**

1. **`data-quality` est *at-least-once* sans magasin idempotent.** Ses agrégats sont des
   compteurs en mémoire, remis à zéro au redémarrage (Prometheus gère les remises à zéro).
   Après un plantage, le lot non commité est relu et peut être compté deux fois dans la
   nouvelle incarnation : acceptable pour un signal de supervision, et c'est pourquoi rien
   d'exact (piste d'audit, facturation) ne doit jamais en dépendre. Le test de plantage
   affirme donc *aucune perte* (chaque événement traité au moins une fois, retard ramené à
   0) et **rapporte** les relectures, au lieu d'affirmer « aucun doublon » comme pour le puits.
2. **Étiquettes à ensembles fermés.** `kind` (énumération du producteur) et `status` des
   inputs sont bornés ; une valeur inconnue devient `other` / `unknown` au lieu de créer une
   série (principe 8). Toutes les séries sont **créées à 0 au démarrage** : un compteur qui
   naît à 1 n'a pas d'échantillon antérieur, `increase()` renvoie alors 0 et l'alerte ne
   partirait jamais pour le tout premier événement. **Même exigence côté producteur** pour
   `qm_audit_dropped_total` (à exporter à 0 dès le démarrage de l'API).
3. **Fenêtre d'alerte « repli » de 3 minutes** (12 scrapes de 15 s) : un événement ne peut
   pas passer entre deux évaluations, et l'alerte se résout ≈ 4 minutes après le dernier repli.
   Chaque seuil des sept règles est justifié dans `alerts/rules.yml`. Sept et non six : ajout
   de « messages en DLQ » (tout message en DLQ est un producteur qui viole le contrat).
4. **« Producteur muet » compare les deux chemins** : des pricings ont lieu (métrique OTLP
   `qm_pricing_duration_seconds_count`) mais aucune valorisation n'arrive dans Kafka depuis
   10 minutes. C'est exactement ce que la séparation des deux chemins (ADR-004) permet.
5. **Le canal de notification n'est pas choisi** (décision du mainteneur : « pas maintenant »).
   Le point de contact Grafana est un *webhook* dont l'URL vient de `ALERT_WEBHOOK_URL` ;
   tant qu'elle est vide, les alertes passent en *firing* dans Grafana mais ne notifient
   personne. `ntfy` (recommandé, auto-hébergé, notification native sur Windows) n'est pas
   construit ; le choisir ne demandera qu'un service Compose et une URL dans `.env`.
   La livraison du webhook est néanmoins **prouvée** par `scripts/alert_e2e.sh` avec un
   récepteur local jetable.
   **Update: the channel is chosen in ADR-017 (ntfy through `ntfy.sh`).**
6. **Recréation des services quand une configuration change** (`scripts/config_hash.sh`).
   Découvert par le test d'alerte : `docker compose up -d` ne recrée pas un conteneur dont
   seul un fichier *monté* a changé, donc Prometheus continuait sans scruter `data-quality`.
   Le hachage des fichiers de configuration de chaque service est écrit dans `.env` puis
   posé en étiquette : un changement de configuration devient un changement de définition et
   Compose recrée uniquement ce service ; configuration inchangée = rien ne bouge.
   `deploy.sh` l'exécute ; en développement, `scripts/up.sh`.

**Écarté.** *Rechargement à chaud de Prometheus* (`--web.enable-lifecycle`) : ne couvre ni
Loki, ni Tempo, ni le Collector. *Compteurs persistés par `data-quality`* : de la complexité
pour un signal qui n'a pas besoin d'être exact.

---

## ADR-014 — Registre de schémas (lot 05)

**Décisions.**

1. **Apicurio Registry 3.1.2, mode de stockage KafkaSQL.** L'état du registre vit dans un
   topic Kafka (`kafkasql-journal`, rétention **illimitée**, déclaré dans `topics.yml`) : pas
   de base de plus. C'est une **exception assumée** au principe « Kafka n'est pas l'archive » :
   ici Kafka *est* le magasin, et perdre le journal ferait perdre tous les identifiants de
   schéma, donc la lisibilité des messages Avro déjà présents. Compensations : export
   `scripts/backup_registry.sh` (dans la même unité de sauvegarde que la base d'audit), et
   la base d'audit garde le payload en `jsonb` lisible sans registre. Apicurio crée ses topics
   internes lui-même (l'API d'administration ignore `auto.create.topics.enable`) ; ils sont
   quand même **déclarés en code** pour rester alignés par `topics.sh`.
2. **Test de fumée fait en premier, comme le lot le demande** : le client officiel
   `confluent-kafka-python` (`SchemaRegistryClient`, `AvroSerializer`) fonctionne sans
   adaptation contre la couche de compatibilité d'Apicurio ; l'alternative **Karapace**
   n'a donc pas été nécessaire.
3. **Schémas laissés au producteur** (décision demandée par le lot) : les payloads
   appartiennent à `quant-modeling` (ADR-002) ; le dépôt ne garde que des **exemples**
   (`schemas/examples/`) pour ses tests et exercices. Le registre est l'endroit où les deux
   dépôts se rencontrent.
4. **Événement entier en Avro, pas seulement le payload.** Un seul schéma par topic, un seul
   identifiant par message ; le contrat d'enveloppe reste vérifié après décodage par le même
   JSON Schema que pour le JSON.
5. **Client de registre minimal dans `qp_common`** (`GET /schemas/ids/{id}`, mis en cache
   indéfiniment car un identifiant est immuable) plutôt que la bibliothèque officielle :
   le sink n'a besoin que de *lire* un schéma par identifiant, et évite ainsi `httpx`,
   `authlib` et `cachetools` dans une image plafonnée à 128 Mo. La bibliothèque officielle
   sert aux tests.
6. **Pas d'authentification sur le registre** : joignable seulement sur `dataplatform` et
   `127.0.0.1`. Un producteur compromis pourrait enregistrer un schéma compatible, mais pas
   en briser un existant (`BACKWARD`). À revoir avec SASL/ACL (lot 06). Extended to Kafka itself,
   with what would reopen it: ADR-025.

**Écarté.** *Confluent Schema Registry* (licence communautaire, ADR-010) ; *registre sur
Postgres* (un second rôle, une seconde base à sauvegarder) ; *Avro seulement pour le payload*
(deux schémas par message, enveloppe non versionnée).

---

## ADR-015 — Chaîne de hachage de la piste d'audit (lot 02, tâche optionnelle)

**Décision.** Chaque ligne de `audit.events` porte `chain_prev` et
`chain_hash = sha256(chain_prev ‖ contenu)`, où `chain_prev` est le `chain_hash` de la ligne
précédente **de la même partition Kafka** (`src_topic`, `src_part`, par `src_offset`). Une
ligne modifiée, retirée ou réordonnée au milieu casse la chaîne à partir de ce point ;
`audit.verify_chain()` (et `scripts/verify_chain.py`) dit où. Migration `0005_hash_chain.sql`.

**Où : dans la base (déclencheur `BEFORE INSERT`), pas dans le sink.** Le sink reste inchangé et
sans état, ce qui préserve ce que le test de plantage a démontré. Un événement relu après un
plantage est ignoré par `ON CONFLICT DO NOTHING` *sans avoir avancé la chaîne* — vérifié : le test
de plantage (kill -9 au milieu de 1 000 événements, 20 relus) laisse 1 000 lignes chaînées
intactes. Une reconstruction complète depuis Kafka reproduit une chaîne intacte (17 130 lignes,
0 rupture). Le déclencheur est `SECURITY DEFINER` (le writer n'a que `INSERT` mais le
déclencheur doit lire la ligne précédente) ; `audit.verify_chain` l'est aussi, pour que
`audit_reader` puisse l'appeler sans droit sur la fonction de hachage.

**Ce que ça prouve, et ce que ça ne prouve pas.** Cohérence, pas complétude :
- détecté : contenu d'une ligne modifié ; ligne retirée ou réordonnée **au milieu** ;
- **non détecté** : lignes retirées à la **fin** d'une partition (rien ne les référence) ;
- **hors périmètre** : la rétention détache les plus anciennes partitions mensuelles — la
  vérification fait confiance au `chain_prev` enregistré de la première ligne restante ;
- un superuser qui recalcule toute la chaîne après une modification la refait cohérente : la
  chaîne se protège de l'oubli et de l'erreur, pas d'un administrateur qui la falsifie
  délibérément (il faudrait ancrer périodiquement le dernier hachage hors de la base).
Les lignes antérieures à la migration gardent `NULL` et sont ignorées.

**Coût.** Une recherche d'index par ligne insérée (`events_chain_lookup_idx`) et 64 octets de
plus par ligne. **Le débit du sink n'a pas été remesuré** avec le déclencheur (mesure de
l'exercice 5 : ≈ 5 500 événements/s sans) ; à quelques événements par seconde c'est sans effet.

**Écarté.** *Chaîne calculée dans le sink* : état en mémoire à recharger à chaque affectation de
partition, redélivrances à neutraliser, et le sink devrait pouvoir lire la table (droit `SELECT`
que le contrat lui refuse). *Table de tête de chaîne mise à jour* : exigerait un `UPDATE`.

---

## ADR-016 — Alignement avec le producteur `quant-modeling` (issues #1, #2, #3)

Le producteur est livré (`quant-modeling` PR #67, son ADR-011) ; trois écarts relevés
en le branchant sont tranchés ici.

**Décisions.**

1. **Une valorisation sans `market_inputs` a son propre statut, `no_market_inputs`**
   (issue #1). Le producteur ne range dans `market_inputs` que les données **lues** dans
   la base de marché ; un pricing sur des paramètres saisis par l'utilisateur a une
   liste vide. La vue `v_valuations_by_status` (0004) le classait `observed` et
   `data-quality` le comptait `clean` : presque toutes les valorisations paraissaient
   pricées sur données observées. Migration `0006` (la 0004 n'est pas modifiée) et
   qualité `no_market_inputs` dans `qp_dq_valuations_total` ; la raison de rejet
   `no_inputs` de `qp_dq_skipped_total` disparaît, ces messages étant désormais comptés.
2. **Le nom de service des logs vient d'abord d'un label de conteneur `service.name`**
   (issue #2), puis de `com.docker.compose.service` comme avant (ADR-012 §2). Le service
   compose de prod de l'API s'appelle `app` alors que ses traces portent
   `quant-modeling-api` : le lien trace → logs de Tempo ne trouvait rien. Renommer le
   service côté producteur recréerait le conteneur en ligne et toucherait son
   `deploy.sh` ; un label dédié ne coûte rien et sert à tout futur producteur.
3. **`http.access` porte `payload.status_code`, pas `payload.status`** (issue #3) :
   l'hypothèse de l'ADR-011 §6 est corrigée ci-dessous. Aucune vue ne lisait ce champ.
   Les autres hypothèses de l'ADR-011 §6 sont confirmées par le producteur.

**Écarté.** *Compter les valorisations sans données comme `clean`* : c'est le biais
corrigé ; *renommer le service compose de l'API* : voir 2.

---

## ADR-017 — Notification channel: ntfy, through the public ntfy.sh server

Closes ADR-013 §5 (the channel had been left to the maintainer's choice).

**Context.** Alerts fire in Grafana but reached nobody. The maintainer works from a
Windows client over Remote-SSH to a headless server and wants a native push, which
needs a relay off the machine. They already run ntfy for `RamTracker`: a long,
unguessable topic on the public `ntfy.sh` server, followed in the ntfy app.

**Decision.**

1. **Same setup as `RamTracker`: `ntfy.sh` with a secret topic**, in its own topic
   (`qp-alerts-<32 hex>`) so platform alerts can be muted or prioritised separately.
   `.env` holds the full topic URL in `NTFY_URL`; the topic name is the only secret.
2. **No relay code.** The Grafana contact point stays a plain webhook. Compose appends
   `?template=grafana&priority=4&tags=rotating_light` to `NTFY_URL`: ntfy's built-in
   `grafana` template (ntfy ≥ 2.14) reads Grafana's webhook JSON, titles the push
   `🚨 [FIRING:n] …` or `✅ [RESOLVED] …` and uses Grafana's `message` as body.
   The contact point sets that message to the alerts' `summary` and `description`
   only; Grafana's default lists every label, value and `localhost` link.
3. **One priority (4, "high") for firing and resolved.** The URL cannot vary with the
   alert status. Acceptable: there are 8 rules, grouped by name, reminded every 4 h.
4. **`NTFY_URL` is empty by default**, so the development stack notifies nobody;
   production sets it. The `alert-channel-not-configured.invalid` fallback is kept.
5. **Tests.** `scripts/alert_e2e.sh` still proves rule → firing → resolved with a local
   receiver standing in for ntfy. `scripts/ntfy_e2e.sh` proves the real leg: Grafana's
   provisioned contact point → ntfy → rendered push, read back from the topic (on a
   throw-away topic in development, on the real one to see it arrive).

**What leaves the server, and why it is acceptable.** This is the only exception to
"self-hosted, no cloud", and it is a deliberate one. A push needs a third party anyway
(Apple and Google push services sit behind every phone notification). What `ntfy.sh`
receives is the alert title and the two annotations: counts and thresholds, built only
from closed label sets (principle 8). No ticker, user, IP or `request_id` can appear.
Messages are kept 12 h by `ntfy.sh`. Anyone who learns the topic name can read those
alerts and post fake ones; rotating it means a new value in `.env` and resubscribing.

**Rejected.**

- *Self-hosted ntfy container.* The phone and the Windows client are off the machine,
  so the server would have to be published through the Cloudflare tunnel, behind
  Cloudflare Access (mandatory for anything exposed here) with an exception for the
  ntfy apps, which cannot go through its browser login. iOS push would still go
  through `ntfy.sh` as upstream. It also adds a service that goes down with the platform it reports on.
  Moving to it later only changes `NTFY_URL`.
- *Pushover*: paid, an account and an API token for the same result.
- *E-mail*: an SMTP relay and credentials to run, and not a native push.
- *A small relay service formatting the JSON*: the `grafana` template does it.

**Learning note.** ntfy is publish/subscribe over HTTP: a `POST` to a topic URL
publishes, and subscribers hold a connection (or rely on Firebase/APNs on phones).
Like a Kafka topic, it has no consumer registry and no access control beyond the
name, which is why the name has to be long and random.

---

## ADR-018 — One Docker stack, production only; scripts refuse to run elsewhere

Closes issue #13.

**Context.** `docker-compose.yml` pins the project name (`name: quant-platform`) and every
`container_name`, so Compose run from **any** checkout drives the same containers and the
same volumes, with that checkout's `.env`. The "development stack" that CLAUDE.md and the
integration scripts assumed never existed. On 2026-11-23, `deploy.sh` run from
`~/quant-platform` recreated production with the development secrets: Kafka refused to start
(cluster id mismatch), and `audit-sink`, `data-quality` and `akhq` stayed down until a
redeploy from `~/quant-platform-prod`. The integration tests had also pushed a test event
into the production audit trail.

**Decision (option 1 + option 3 of the issue).**

1. **No development stack.** The only stack is production, driven from
   `~/quant-platform-prod` (`QP_PROD_DIR` overrides the path). `~/quant-platform` is for
   editing, `scripts/make.sh` and `pytest` only. `scripts/up.sh`, which only existed for the
   imaginary development stack, is removed: `deploy.sh` is the single way to start or
   update the platform.
2. **Guard in code, not in memory.** `scripts/lib_prod.sh` (and `scripts/prod_guard.py`
   for Python) provides `require_prod_worktree`: every script that runs Compose or reads
   `.env` exits with code 2 and prints the right command when its checkout is not the
   production worktree. It compares the **resolved** paths, so a symlink cannot fool it.
3. **Explicit consent for tests with side effects.** Scripts that stop or recreate a
   production service, or write test events into the append-only audit trail (`smoke.sh`,
   `crash_test.sh`, `audit_e2e.sh`, `dq_*`, `telemetry_e2e.sh`, `alert_e2e.sh`,
   `ntfy_e2e.sh`, `registry_test.py`), also require `QP_PROD_TESTS=1`. Stopping the sink
   or `data-quality` is safe (Kafka keeps the messages, the API spools if Kafka is down),
   but it should never happen by accident. Their test rows stay forever, under tagged
   usernames (`crash-…`, `smoke`, …).
4. **Destructive work goes to the lab** (`scripts/lab_up.sh`, WP 06): separate project,
   no shared network, no published port. `down -v`, configuration experiments and broker
   kills happen there.
5. **Consequence:** a branch is tested against the real stack only once merged and
   deployed. Unit tests and `make.sh` run on the branch; anything with Kafka or Postgres
   runs on `main`, or in the lab.

**Rejected.** *A real development stack* (option 2): a second Kafka, Postgres, Grafana,
Loki, Tempo and Prometheus would cost about the platform's own RAM on a server shared with
AAD runs of ~20 GB, and the `dataplatform` aliases (`kafka`, `qm-audit`) would collide, so
the dev stack could not be reached the way the API reaches production anyway. *A per-checkout
`COMPOSE_PROJECT_NAME`*: with fixed container names, Compose would fail with a name
conflict (safe, but cryptic), and `init_env.sh --sync` could copy the variable into the
production `.env`. *Documentation only*: that is what failed on 2026-11-23.

**Learning note.** Docker Compose identifies "its" containers through the label
`com.docker.compose.project`, not through the directory it is run from. Two checkouts with
the same project name are therefore the same deployment, whatever their files say:
`docker inspect <c> --format '{{index .Config.Labels "com.docker.compose.project.working_dir"}}'`
shows which checkout last created a container.

---

## ADR-019 — Topics for `xva.valuation`, `backtest.run` and `admin.site_pages`

Closes issue #11 (counterpart of HadrienT/quant-modeling#344, producer PR
HadrienT/quant-modeling#353).

**Context.** The `quant-modeling` API emits three event types that had no topic in the
contract. Its router raises `UnroutableEvent` for them, so they sit in its local spool
(62 lines on 2026-11-20, back to 2026-11-18): an xVA cannot be replayed from the audit trail,
and the backtest runs (quant-modeling WP 24) leave no record on the platform.

**Decision.** Three new topics, declared in `topics/topics.yml` and `docs/contract.md` §2:

| Topic | Type | Key | Partitions | Retention |
|---|---|---|---|---|
| `qm.audit.xva.v1` | `xva.valuation` | `username` (or `anon:<ip hash>`) | 3 | 90 d |
| `qm.audit.backtest.v1` | `backtest.run` | `username` (or `anon:<ip hash>`) | 3 | 90 d |
| `qm.audit.admin.v1` | `admin.site_pages` | `username` | 1 | 90 d |

1. **One topic per subject, like `qm.audit.valuation.v1`**: one schema and one retention
   per topic, so one registry subject (`<topic>-value`) once the producer moves to Avro.
   Payloads stay JSON for now and belong to the producer (contract §5).
2. **Key `username`**: the order that matters for audit is one user's sequence of actions,
   and Kafka orders only within a partition. 3 partitions on the two user-facing topics,
   for the same learning reason as the others; **1 on `admin`**: rare events, all from
   admins, where a total order is worth more than spreading.
3. **No sink change.** `audit-sink` subscribes to
   `^(qm\.(audit|dataquality|assistant)\..+|qm\.http\.access\.v1)$` and picks the topics up
   at its next metadata refresh; it stores them in `audit.events` like the others, without
   reading the payload. `data-quality` keeps its explicit list: none of the three is a
   data-quality signal today.
4. **Order of deployment.** Kafka does not auto-create topics
   (`KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`): this change is deployed first (`topics-init`
   creates the topics on `deploy.sh`), then the producer PR. Until then nothing changes on
   the producer side; once it is deployed, its spool republishes what is waiting, with the
   original `occurred_at` (so the rows land in the right monthly partition).

**Rejected.** *Putting them on `qm.audit.valuation.v1`*: one topic would carry several
payload schemas, which breaks "one topic = one subject" in the registry and mixes
retentions. *One generic `qm.audit.misc.v1`*: the same problem, plus no per-subject replay.

**Learning note.** Adding a topic never touches the existing ones: no rebalance of their
partitions, no change of offsets. A consumer subscribed by **regex** (the sink) discovers
the new topics at its next metadata refresh (`topic.metadata.refresh.interval.ms`, set to
30 s in `sink/audit_sink/__main__.py`) and triggers one rebalance of its group; a consumer with an **explicit list**
(`data-quality`) never sees them, which is why the regex was chosen for the archive.

---

## ADR-020 — A second producer: `quant-trading`'s audit events

Closes issue #16 (counterparts HadrienT/quant-trading#3, lot T2, and
HadrienT/quant-trading#7, lot T6; producer decisions in quant-trading ADR-012 and ADR-019).

**Context.** `quant-trading` is the execution service (paper trading on Interactive Brokers).
Every decision, order state change, execution, reconciliation, risk verdict, kill switch action,
book cash event and operating alert goes to the audit, in this contract's envelope, through a
transactional outbox (written with the book entry, then published; `event_id` makes the
publication idempotent). Its outbox already writes these envelopes, to a JSONL spool until the
topics exist. Trading records must outlive web requests by years, which the global 12-month
retention of `audit.events` could not express.

**Decision.**

1. **Eight topics, one per type**, `qm.trading.<subject>.v1`, declared in `topics/topics.yml`
   and `docs/contract.md` §2: `decision`, `order`, `execution`, `reconciliation`, `risk`,
   `kill_switch`, `book`, `alert`. The last two were added by the producer (its ADR-019): cash
   flows, variation margin, expiries, exercises, assignments, adjustments; and its operating
   alerts, real or drill. One topic per subject, as in ADR-019 here: one schema and one
   registry subject per topic.
2. **`qm` is the platform's namespace, not quant-modeling's prefix.** The convention stays
   `qm.<domain>.<subject>.v<N>`; the domain says what the event is about and
   `producer.service` says who emitted it. A domain belongs to one producer (`trading` to
   `quant-trading`, `audit`/`http`/`assistant` to `quant-modeling`).
3. **Key: the account**, 3 partitions, 90 days in Kafka. What must stay in order is one
   account's sequence of one type (an order's life, its executions); same key, same
   partition. 3 partitions now, although one paper account leaves two idle, because raising
   the count later moves keys between partitions and breaks that order during the change.
   Nothing orders events **across** topics: the book, not Kafka, is the total order, and each
   payload carries the book event and its timestamp.
4. **Retention in the audit database: 60 months for `trading.*`** (migration `0007`).
   MiFID II (Directive 2014/65/EU, Art. 16(6)) and MiFIR (Regulation 600/2014, Art. 25) keep
   records of orders and transactions at least five years; Delegated Regulation 2017/580
   (RTS 24, order data kept by trading venues) lists what an order record holds. A paper account is not
   bound by them: this is the desk practice, adopted because the project is meant to learn it.
   Retention stays a whole-partition operation (a partition mixes every type and a row-by-row
   `DELETE` is forbidden), so a policy **holds** a monthly partition: `audit.retention_policy`
   lists `(type_pattern, months)`, `audit.retention_holds()` names the partitions past the
   global window that one of them keeps, and `audit.drop_expired_partitions()` skips them.
   The maintenance prints each hold.
5. **`username`** carries the operator when a person acts (a manual order, a kill switch
   trigger or re-arm, a drill), `null` when the service acts alone. `request_id` and
   `trace_id` are `null`: there is no HTTP request behind a trading event.
6. **Sink**: its regex gains `trading`:
   `^(qm\.(audit|dataquality|assistant|trading)\..+|qm\.http\.access\.v1)$`. A test now
   checks that every topic of `topics.yml` except the DLQ matches it, so the next new domain
   cannot be forgotten. `data-quality` keeps its explicit list.
7. **Alerts and dashboard**, read from the audit trail (Postgres data source), not from the
   service's metrics: the page rests on the same records as the post-mortem, and the
   platform needs no access to the trading host. New group `quant-trading` in
   `alerts/rules.yml`, routed to ntfy like the others:
   - `qt-kill-switch`: an account whose latest kill switch event is a trigger. A **state**:
     it fires until the re-arm is audited.
   - `qt-reconciliation-break`: an account whose latest reconciliation is not clean (state).
   - `qt-broker-disconnected`: an account whose latest broker alert is a disconnection older
     than 5 minutes (the Gateway's own reconnections are shorter).
   - `qt-critical-alert`: any other critical `trading.alert` in 3 minutes (unknown order,
     failed send, halted trading day…). Drills fire it on purpose: quant-trading's lot T6 is
     done when each alert has fired once in an exercise.
   Dashboard `grafana/dashboards/trading.json` (uid `qt-trading`): the same four states, the
   activity by type, and the alerts, kill switch, reconciliation and risk records.
8. **Order of deployment**: this change first (`topics-init` creates the topics, the sink
   subscribes at its next metadata refresh, `audit-migrate` applies `0007`), then the producer
   switches its publisher from the JSONL spool to Kafka. Its outbox republishes what waits,
   with the original `occurred_at`.

**Rejected.**
- *A separate prefix (`qt.trading.…`)*: the prefix would then say who produced the event, which
  `producer.service` already says, and every consumer regex would grow per producer.
- *Key by strategy*: the kill switch, reconciliation and limits act per account, and one
  strategy's orders on two accounts are two independent sequences.
- *A separate table `audit.trading_events` with its own retention* (option (b) of ADR-011 §5):
  a contract change for the sink, the grants, the hash chain and every view, to save disk.
  The cost of holds is measured instead: about 80 MB a month today (`pg_total_relation_size`
  per partition, 2026-11: 83 MB), so five years of every type is about 5 GB. If that becomes a
  problem, (b) is the way out, and a new ADR.
- *Alerts on quant-trading's Prometheus series* (`qt_*`, written to a node_exporter textfile):
  nothing here scrapes that host today, and an alert on a metric can disagree with the
  record. Kept as a later addition for freshness (outbox lag), where the audit trail cannot
  see what has not arrived.

**Learning note.** A retention *policy* that only lengthens is cheap to make safe: the worst
case of a mistake is keeping too much. One that shortened would need to remove rows from a
partition, which is exactly the `DELETE` the append-only rule forbids; that is why legal
retention on a mixed table is always "the longest requirement wins".

---

## ADR-021 — Supervision of quant-trading: its metrics, paging by the catalog's flag, drills

Closes issue #17 (counterpart HadrienT/quant-trading#7, lot T6; producer side: quant-trading
ADR-023). Extends ADR-020 §7 and corrects two of its rules.

**Context.** quant-trading provides two things and leaves dashboards and alert rules to this
repository: `trading.alert` events with a catalog that says which alerts page
(`supervision/catalog.py`), and service metrics `qt_*`, written every minute by `qt metrics`
to node_exporter's textfile directory on the host (`quant_trading.prom`). Drills
(`qt drill fire`, `drill: true`) must reach the page like real alerts, be marked as drills,
and stay out of incident statistics.

**Decision.**

1. **A `node-exporter` service reads only that directory**:
   `prom/node-exporter:v1.10.2`, every default collector off, `--collector.textfile` on,
   the host directory `QT_TEXTFILE_DIR` (default `/var/lib/node_exporter/textfile_collector`,
   quant-trading's path) mounted read-only. Prometheus job `quant-trading` keeps only `qt_*`
   and `node_textfile_*`. The host's own metrics are not collected: they are not this
   platform's business. Labels are bounded (account, kind, alert, severity, step, currency).
2. **Paging follows the catalog's `page` flag, through a label.** Every trading rule carries
   `page: "yes"` or `page: "no"`. `alerts/policies.yml` routes `page="no"` to a second
   contact point, `quant-platform-low`: the same ntfy topic at priority 2 (no sound). Every
   other alert pages as before. The event carries no `page` field, so the rules mirror the
   catalog's list of paging alerts (eight names, as of quant-trading 5495c6e). A new paging
   alert there is a change of `qt-paging-alert` here.
3. **Event rules, one alert instance per `(alert, drill)`**: the query returns one row per
   alert name and drill flag, which Grafana turns into labelled instances.
   - `qt-paging-alert`: the catalog's paging alerts, within 3 minutes.
   - `qt-notice-alert`: the others of severity warning or critical, routed low. Info
     (`broker_reconnected`) is not sent; it would arrive after every nightly Gateway reset.
   - The summary starts with `DRILL:` for an exercise.
4. **Drills correct two rules of ADR-020.**
   - The broker state rule now ignores drills: a drilled disconnection is never followed by a
     reconnection, so it would have held the state for good.
   - The real `kill_switch_triggered`, `realtime_limit_breach`, `reconciliation_break` and
     `broker_disconnected` are left to the state rules (no double page). Their drills page
     through `qt-paging-alert`, since a drill never touches the kill switch or the
     reconciliation. Before, a drill of these four paged nothing.
   - Dashboard counts of incidents exclude drills; drills have their own count.
5. **Metric rules and their thresholds** (each justified in `alerts/rules.yml`):

   | Rule | Condition | Severity, page |
   |---|---|---|
   | `qt-orders-unknown` | `qt_orders_unknown > 0` for 5 min | critical, yes. The event already paged; this is "still unresolved" |
   | `qt-outbox-backlog` | oldest pending audit event > 10 min (relay every minute) | critical, yes. Every trading alert is blind meanwhile |
   | `qt-reconciliation-stale` | last reconciliation > 96 h (a long weekend is about 89 h) | warning, no. Backstop to `trading_day_halted` |
   | `qt-metrics-stale` | `quant_trading.prom` not rewritten for 5 min, or unreadable | critical, yes. The two metric rules above would read old values |

   The kill switch and reconciliation breaks keep their audit-trail rules (ADR-020); the
   matching gauges are shown, not alerted on twice. "No data" is OK on every metric rule:
   the platform runs before quant-trading is installed.

**Rejected.**
- *A full node_exporter on the host (systemd)*: a host install outside "everything is code"
  here, and host metrics nobody asked for.
- *Asking the producer to add `page` to the payload now*: the cleaner contract, and the way
  to retire the mirrored list. It is a payload change, which belongs to quant-trading, so it
  is suggested there rather than decided here.
- *Leaving drills out of the page*: T6 is done only when each alert has reached the operator
  once.

**Learning note.** An alert built on an *event* says "this happened" and resolves by itself
when the window passes. One built on a *state* says "this is still true" and resolves only
when the world changes. A trading desk needs both for the same incident: the page when the
order went unknown, and the reminder while it stays unknown. Each must be clear about which
of the two it is, or the operator gets two pages for one fact, or none for a drill.

---

## ADR-022 — `trading.strategy`: quant-trading's strategy registry in the audit trail

Closes issue #22 (counterpart HadrienT/quant-trading#15, producer side its ADR-029; the
fingerprint is quant-backtest's, HadrienT/quant-backtest#33). Extends ADR-020.

**Context.** quant-trading now keeps a registry of the strategy scripts allowed to trade,
keyed by their quant-backtest fingerprint, each with a status (`paper` or `suspended`).
Every change is a book event, written to its outbox like the other `trading.*` events.
Without a topic, the relay cannot publish them: they wait in the outbox, unacknowledged,
and `qt-outbox-backlog` (ADR-021) pages.

**Decision.**

1. **A ninth trading topic, `qm.trading.strategy.v1`**, type `trading.strategy`, with the
   same rules as the eight of ADR-020: key the account, 3 partitions, 90 days in Kafka,
   60 months in the audit database (the `trading.%` policy of migration `0007` already
   covers it). Payload, the producer's: `{book_event_type, account, mode, event}`, where
   `book_event_type` is `strategy.registered` or `strategy.status_changed`.
2. **Nothing changes in the sink or the database.** The sink's regex already takes every
   `qm.trading.*` topic, and the test written for ADR-020 checks it against `topics.yml`.
   This is that test paying off: a new subject is one line in `topics.yml`.
3. **Dashboard**: a "Strategy registry" table on the Trading dashboard, over the whole
   history (a registration may be months old): one row per fingerprint, its latest
   registration, and its status, the latest `strategy.status_changed`, `paper` when there
   is none.
4. **No alert.** A suspension is an operator's decision, audited with its reason and
   operator; it is not an incident. If quant-trading suspends a strategy by itself one day,
   it raises a `trading.alert`, which the catalog already routes.
5. `trading.decision` events now carry `event.fingerprint`, the registered script that
   decided. Nothing to change here: the payload is the producer's and is stored as is.

**Order of deployment**: as in ADR-020 §8, this change first (`topics-init` creates the
topic at the next `deploy.sh`; the sink subscribes at its next metadata refresh), then
quant-trading's relay publishes the events waiting in its outbox, with their original
`occurred_at`.

**Rejected.**
- *Put registry events on `qm.trading.book.v1`*: they are book events on the producer side,
  but a different schema and a different reader; one topic per subject (ADR-019, ADR-020).
- *Key by fingerprint*: the order that matters is a registration before its status changes,
  for one strategy. Keying by account keeps that as long as a fingerprint is registered on
  one account, which is the case today; it also keeps the rule of ADR-020 that every trading
  topic is keyed by account. If a strategy ever runs on several accounts, each account's
  registry is its own sequence, which is still correct.

**Learning note.** The registry is a small *event-sourced* table: the audit trail holds
only "registered" and "status changed", and the current state ("which strategies may
trade now") is computed by taking the latest event per key. That is the same `DISTINCT ON`
pattern as the kill switch and reconciliation states, and it is why nobody needs `UPDATE`:
the state is a query over history, not a row that is overwritten.

---

## ADR-023 — The trial ledger, stated to the audit trail: `backtest.trial`

**Status: accepted** by the maintainer on 2026-12-23, as written. Closes issue #24
(counterpart HadrienT/quant-modeling#623; the ledger is quant-backtest's ADR-014).
`quant-modeling` emits the event since 2026-12-24 (its #856, merged in its PR #867).

**Context.** `quant-modeling` keeps a trial ledger: one row per backtest run made in a research
family, failed runs included, because an honest deflated Sharpe ratio needs every trial. It is a
SQLite file on the API's volume, append-only by triggers, each row holding the SHA-256 of the
row before it. The audit trail holds one `backtest.run` event per **completed** run, with
`family_id` and `trial_ids`, no hash, and none for a failed run. Issue #24 asks for a check
that the two agree, as tamper evidence.

What the ledger proves alone is less than it seems. Checked with the producer's own code on a
synthetic file (2026-12-23), its `verify()` answers "intact" after the last rows are deleted,
after all of them are, after a row is rewritten and the chain recomputed, and after a trial's
stored returns are deleted. It finds only the edit that forgets the hashes, and nothing calls it
outside the tests.

**What the chain proves once a hash is copied outside.** `row_hash(n)` covers `row_hash(n-1)`,
so it commits to the content of rows 1 to n. Kept where the ledger's owner cannot change it, one
hash is enough to show later that any of those rows changed, was removed or was inserted. It does
**not** prove that a row was true when written, that every trial was recorded, or anything about
rows after the last copied hash. The platform cannot recompute a hash: it covers the ledger's
`owner` key, which never leaves the producer, and the statement carries neither the script nor
the request (`backtest.run` does carry the request of a run that completed). So the platform
checks that the statements agree over time, not that they are true.

**Options weighed.** What each one detects:

| Failure | 1. Read-only admin route, polled, its last answer kept | 2. One event per row (the issue's) | 2 + the last row stated again daily |
|---|---|---|---|
| Rows rewritten, chain recomputed | at the next poll | at the next run | within a day |
| Row edited in place, hashes left alone | only if the route runs `verify()` | no | within a day (`verify()` in the statement) |
| Ledger cut at its end | at the next poll | at the next run | within a day |
| Row whose event was lost | completed: at the next poll, among false alarms (below). Failed: it has no event | at the next run, or by the run that cites it | the same, and the last row heals at the next start |
| Event whose row was deleted | at the next poll | at the next run | within a day |
| Failed row added and removed between two looks | no | at the next run | within a day |
| Trial never written to the ledger | no | no | no |

Option 1 is given here in its strong form. A poller that keeps nothing, as the issue describes it,
sees neither a rewrite nor the loss of a failed row, because `backtest.run` holds no hash.
In the strong form it detects about as much as the recommendation, and it asks less of the
producer. It is still set aside, for where it must keep what it read. That memory has to be
durable, append-only and out of the producer's reach, so it belongs in the audit database, which
only `audit-sink` writes: the poller would have to turn each answer into an event. It would be the
daily head again, pulled instead of pushed, plus a service that does not exist, a credential for an
admin route of the site, and a dependency on the API being up. If the maintainer prefers that
`quant-modeling` exposes a route and emits nothing, this is the form to build, and the views of
decision 4 would serve as they are.

In every form, the rule as the issue states it ("every completed row has a `backtest.run`") is not
true: a report or a validation that fails **after** its rows were written leaves completed rows
without an event (`run_report` and `run_validation` in `backtest/family.py`). It would raise false
alarms, so such rows are shown on the dashboard and are not a finding.

**Decision (recommended): option 2, with the last row stated again.**

1. **A new type `backtest.trial` on its own topic `qm.audit.trial.v1`** (contract §7): one event
   per ledger row, failed ones included, with `trial_id`, `family_id`, `status`, `previous_hash`
   and `row_hash`. `reason` says why the row is stated: `recorded` (just written), `head` (the last
   row again, at each start and at least daily, with the answer of `verify()`), `resent` (a lost
   event replaced). One type and one schema for the three: a head is a row.
2. **Key `producer.service`, one partition**: a hash chain is a total order.
3. **The event names nobody, but a family can.** `username`, `request_id` and `trace_id` are `null`
   and the ledger's `owner` key stays out: the ledger was built so that deleting an account makes
   its rows anonymous. `family_id` is another matter: every `backtest.run` of the family carries it
   beside a `username`, so a join names the account. For a completed row that its run cites, this
   adds nothing, the run says it already. For a **failed trial** it would tie the failure to an
   account, in a table nobody can correct. So a failed row states `family_id: null` (proposed
   default, **for the maintainer to confirm**). The check loses nothing: the rows a run says it added
   or reported on are completed ones, and the row's hash covers the family anyway.

   **This protects only a part of the failed rows.** The page asks for its reports with
   `record=false`. The `backtest.run` of such a report carries `ledger_up_to`, the last row of the
   family, beside the username and the family (`run_report` in `backtest/family.py`, `payload` in
   `backtest/record.py`). When the family's last run failed, that row is the failed one. The number
   does not say so, but this event does, by its `status`, and a join gives the account. The page
   reads the report on screen again after each run, failed ones included, so this is no rare case.
   The promotion event proposed in PR #29 has the same number, `up_to`. So `null` here protects the
   failed rows that no report counted last. To protect the others, `ledger_up_to` and `up_to` must
   change in `quant-modeling` so that they never name a failed row. **Doing only one of the two does
   not keep failed runs away from accounts.** That change is an option in the producer's list: a
   report's replay reads the ledger up to this row, so what it would lose must be checked first.

   What remains in any case: a completed row whose run failed afterwards states a family that no run
   ties to that row; and the rows around a failed one, or its time, can suggest whose it is: the
   `http.access` event of the request already holds the username, the route and the status code.
   Alternatives:
   - *the family on failed rows too*: the dashboard then counts the failures of each family, and
     every failed row leads to an account, for as long as the partition is kept;
   - *a keyed hash of the family on failed rows* (HMAC, key held by the producer, as for the IP):
     failures are counted per pseudonym, for as long as the key does not change.

   The check does not compare the family of a failed row, so this choice can change later without
   a false `rewritten_row`. How long any of this is kept: the monthly partition decides, 12 months, or
   60 when it holds a `trading.*` event (migration `0007`), whatever the type of the row.
4. **The check is SQL in the audit database** (migration `0008`): `audit.v_trial_ledger_problems`,
   one row per finding, nine kinds. Not in `data-quality`, whose counters must never feed anything
   exact (ADR-013 §1). No new service, no new credential: Grafana reads it as `audit_reader`, as
   for quant-trading (ADR-020 §7). It is evaluated every 5 minutes on the audit database's only
   CPU, so its work must grow with the events and not with their square, a wrong ledger included:
   a test counts the rows its plan goes through. Measured on a throwaway Postgres with 1 CPU and
   512 MB, on an intact ledger and on one emptied and then stated up to 1,095 times: about 0.5 s
   for 5,000 ledger rows, 2 to 2.5 s for 20,000.
5. **The chain decides, not the ids.** SQLite documents increasing ids, not consecutive ones. A
   gap is a lost event only when the hashes do not link across it.
6. **Rows older than the change are not backfilled.** The first row stated commits to all of
   them; from then on a change in any of them shows. They just cannot be named one by one.
   `backtest.run` events that cite them are not compared.
7. **Delay and clocks.** A row's event can wait in the producer's spool. Kafka down delays every
   event alike; the case that matters is one event spooled while the next one goes through, and the
   spool is republished about 30 s after the broker answers. The alert waits 15 minutes. A ledger is
   called shrunk only when both the clock and Kafka's order say so: a wrong clock misleads the
   first, the spool the second. An event dated in the future does not keep a silent ledger alive.
   One case stays silent for a while: rows stated while the clock was ahead (5 days, say), then cut.
   They show once that date has passed, or at the next run.
8. **A lost event is replaced, not excused.** The producer can lose one if it dies between the
   ledger's commit and Kafka's acknowledgement (ADR-006). A resent row must link on both sides, and
   the next row, stated at the time, already committed to it: it cannot come back changed.
   *The transactional outbox* is what ADR-006 calls the right answer when an event accompanies a
   business write; a ledger row is one, and `quant-trading` has an outbox. It is recommended to the
   producer in a lighter form: the ledger already **is** the outbox, durable and in order, and only
   the cursor is missing, the last row that Kafka acknowledged. Kept beside the ledger (whose tables
   take no update), it lets each start state every row after it: a crash then delays a statement
   and does not lose it. An event copied into an outbox table in the same transaction would add
   nothing to that. The platform needs nothing more either way: a row stated twice with the same
   content is one row. Without the cursor, the daily head replaces the last row only, and a crash in
   the middle of a validation grid leaves a `missing_event` for a person to close.
9. **Alert `qp-trial-ledger`**, low priority (`page: "no"`), one instance per ledger
   (`producer.service`) and kind. **It does not end with time.** Once a rewritten ledger has taken one
   more row, its daily head agrees with itself again and brings no new evidence, although the
   ledger is as wrong as before. So a finding holds until an event closes it, a person mutes it
   (runbook), or its events leave the audit trail. What closes what:
   - a lost row sent again closes `missing_event` and `run_cites_unknown_row`;
   - a later **healthy head** closes `ledger_altered`, and `ledger_shrunk` if it is at least as high as
     the row that was missing. Healthy: `verify()` passes, and the row has the hash stated for it
     first, which commits to every row before it. It must come after the evidence by the clock and
     by Kafka's order. As long as its statements are honest, a ledger cut or rewritten, then used
     again, can close these two, but not go silent: its new rows contradict the first statements or
     do not link to them, and that finding stays. A test plays random histories of runs, cuts,
     rewrites, edits and restores to check it;
   - `malformed_event` ends after 7 days (a producer's bug, which no event can close), and
     `ledger_silent` 30 days after the last statement, unless the service is alive. The sign of life is
     an `http.access` event of the last 48 hours. `backtest.run` would miss an API that runs, states
     nothing, and has no visitor making a backtest;
   - **nothing closes `rewritten_row`, `broken_chain` or `wrong_family`.** After a legitimate restore
     that lost rows, the maintainer mutes the finding again every month until its events expire (12
     or 60 months). No event can prove that a restore was legitimate, and an event that said so
     would be written by the API that is being checked.

   *Alternative for the maintainer*: every kind ends 7 days after its last evidence. Quieter, since
   a past incident needs no muting, but a ledger rewritten and then used would go quiet after a week.

**Order of deployment**: this change first (`topics-init` creates the topic, `audit-migrate`
applies `0008`), then the producer. If the producer goes back to an older version, `ledger_silent`
and `run_cites_unknown_row` fire: that is right, the evidence has stopped. A merge into `main` is live
at the next `deploy.sh`, and a reboot runs it: from then on `0008` cannot be edited, only followed
by another migration.

**What it does not cover.**
- **False statements.** Whoever can change the file and write to Kafka as this service can hide a cut
  for good, with one false `previous_hash` in the statement of the first row added after it (the hash
  of the last row cut). The platform cannot recompute a hash, so it cannot tell. The honest heads of
  the rows that follow find nothing. Only an honest statement of that same row, or comparing the file
  with the statements, does. Stating the old last row again as a `head` also closes `ledger_shrunk`,
  until the next honest head.
- **Who can write to Kafka as this service**: the API, and also any container on `dataplatform` and any
  process on the host, since Kafka's listeners have no authentication (issue #31).
- So the check is evidence against an accident, a bug, or an edit of the file by someone who does not
  also write false statements. It is no evidence against a compromised API, nor against the person who
  holds the ledger, the audit database and this repository. A trial run outside the site is never seen.
- What is not in the chain: the research families, their closures (a family reopened by an edit is
  not seen) and the stored returns. `verify()` compares each stored series with its digest, but
  not each trial with a series that is still there: a deleted series is not found, and deleting a
  **damaged** one makes `verify()` pass again, which closes `ledger_altered`. Contract §7 asks for
  more than `verify()` does today: `null` only when no series is missing either.
- An emptied ledger has no last row to state. It shows as `ledger_silent` after 48 hours, or at the
  first head after a new run as `ledger_shrunk`, with one `missing_event` for the rows skipped.
- If Kafka's own volume is lost, its offsets start again at 0. Until they catch up, a cut shows at the
  next run instead of the next head, and a repaired ledger does not close its finding. This
  repository's own chain has the same limit (ADR-015).

**Rejected.**
- *Hashes added to `backtest.run`*: no topic to create, but no event for a failed run nor for a
  run that fails after its rows were written, which are the rows one would want to lose.
- *The daily head alone, without one event per row*: one event a day would already protect the
  whole past. It would not say which row was lost, and rows added and removed between two heads
  would leave no trace.
- *The producer compares by itself* (it can already read the audit database for its replay): the
  one being checked would do the checking.
- *Mounting the ledger's file read-only here*: the platform would depend on another repository's
  SQLite schema and read every user's scripts.
- *`backtest.trial` on `qm.audit.backtest.v1`*: another schema, another key and another order; one
  topic per subject (ADR-019).
- *A longer retention for these events*: not needed. Each daily head commits to the whole past, so
  the evidence is as strong with one year of them as with five; only the detail per row goes.

**Learning note.** A hash chain is a *commitment*, like a sealed envelope: it reveals nothing and
proves nothing until someone else holds the seal. Kept next to the data it protects, it guards
against accidents. Copied elsewhere, regularly and honestly, it guards against the owner too. That is what
certificate transparency logs do, and what ADR-015 named as missing from this repository's own chain.

---

## ADR-024 — `backtest.promotion`: a strategy promoted from quant-modeling to quant-trading

**Status: accepted** by the maintainer on 2026-12-23, as written. Closes issue #25
(counterpart HadrienT/quant-modeling#768, item 1). `quant-modeling` emits the event since
2026-12-24 (its #856, merged in its PR #867). ADR-023 came with PR #27; the two do not depend on
each other.

**Context.** `quant-modeling` promotes a strategy from a report of a research family (its ADR-012).
It runs the report again, applies seven checks (three statistical criteria, four integrity checks)
and, when all pass, returns the package that `quant-trading` registers. The only trace is the
request's `http.access` event: an account, a route without its ids, and a status 200 that is the same
for a grant and for a refusal. The audit trail holds the two ends, `backtest.run` before and
`trading.strategy` after, and not the decision between them. The facts on the producer below were
read in its code (`origin/main`, 5408d50c, 2026-12-23).

**Decision.**

1. **A new type `backtest.promotion`, on its own topic `qm.audit.promotion.v1`** (contract §2): one
   topic per subject, as in ADR-019. Key `username`, one partition, 90 days: rare events, all from an
   account, as for `admin`. A family belongs to one account, so its promotions stay in order. Nothing
   orders them against the family's runs, which are on another topic. Nothing needs to: the payload
   names the ledger rows. The last one counted is `up_to`, as in the package, the route and the issue.
   `backtest.run` calls it `ledger_up_to`: that payload serves seven kinds of run, and the prefix says
   what the number is about. Here everything is about one ledger.
2. **The platform changes by one line, in `topics.yml`.** The sink takes every `qm.audit.*` topic and
   reads neither the type nor the payload. No migration, no view: nothing here reads the event.
3. **Three outcomes, which fix what can be `null`.** `granted`: a package was built, not necessarily
   received. `refused`: the checks ran and one at least failed; there is no package, so
   `report_sha256` is `null`, and a registration can never match a refusal. `not_judged`: the family is
   the account's and holds the trial, but no verdict was reached. Its `reason` has two values, which are
   the two ways out of the producer's `promote()`: `run_failed` (the report could not be run again)
   and `not_promotable` (`NotPromotable`, for which the contract lists the four causes).
   The rule does not use the HTTP status. FastAPI answers 422 to an invalid parameter before anyone
   checks whose family it is, and that request must leave no event.
4. **One event per request.** `event_id` identifies the request, not the package. It makes a
   *redelivery* harmless, and only that: the key of `audit.events` is `(event_id, occurred_at)`, so
   two requests are two rows even with an id computed from the package. That is right: asking again
   is a fact too. To count packages, count distinct `report_sha256`.
5. **The link to `quant-trading` is `report_sha256`**, a required field of the package that
   `strategy.registered` carries (issue #22), with the fingerprint. The contract gives the query.
   *Not `package_sha256`*, although both sides have a field of that name. The page downloads the
   package through JavaScript, which writes `0.0` as `0`, and every granted package holds such a
   number. The digest of the downloaded file, canonical or not, is not the one the server computed
   (measured with Node 20 on synthetic data, HadrienT/quant-modeling#836). `report_sha256` escapes this
   only because it is copied, not computed again. **To confirm in `quant-trading`**, whose code was not
   read for this ADR.
6. **The event names the person, on purpose.** `username` is the account that asked, never `null`. A
   promotion is an act someone answers for, like a kill switch (ADR-020 §5) or an admin action.
   Investment firms must record it: Delegated Regulation (EU) 2017/589 (RTS 6), Art. 5(7), asks for
   records that tell who made and who approved a material change to trading software. A paper account
   is not bound by it; this is the practice, as in ADR-020 §4. What the event ties to that account:
   - *the strategy it wanted to trade, and the verdict*: new, and the purpose of the event;
   - *the family and the promoted trial*: known already, `backtest.run` carries both with the username;
   - *the last row counted, which can be a failed run*, beside the username and the family. A refusal
     can name one, whichever check failed. So can a grant: `every_trial_counted` passes only when
     `up_to` is the family's last row, and the last run may have failed. The link is not new:
     `backtest.run` already makes it, as `ledger_up_to`, for each report on an earlier trial. So `up_to`
     is stated as it was counted (see below);
   - *a failed run asked for by itself*: no trial is named. `not_promotable` states the family and the
     account. That is a first link between them only when every run of the family failed;
   - *someone else's family*: no. That request leaves no event, so the trail never holds a family next to
     an account that does not own it, nor text typed in a URL.

   **Failed runs, together with PR #27: a choice for the maintainer.** PR #27 leaves the family out of a
   failed run's row. But `ledger_up_to` of `backtest.run` today, and `up_to` of this event tomorrow, can
   give that run's row number beside the username and the family. The event of PR #27 says that the row
   failed, and a join gives the account. Either that `null` is accepted as a partial protection (what is
   written here), or **both** `ledger_up_to` and `up_to` change in `quant-modeling`, so that neither ever
   names a failed row. Doing only one of the two does not keep failed runs away from accounts. A
   report's replay reads the ledger up to `ledger_up_to`: what it would lose must be checked first.

   The event outlives the account: 12 months, or 60 when its monthly partition holds a `trading.*`
   event (ADR-020 §4), which is every month in which `quant-trading` runs.
7. **A promotion never waits for the platform.** `emit()` does not raise and does not block; with Kafka
   down, the event goes to the API's spool. So **a package can leave without its event ever arriving**:

   | How | How one knows |
   |---|---|
   | the API is killed before Kafka acknowledges: 20 ms when the broker answers (ADR-006), but up to 30 s when it does not, because the event waits in memory (`message.timeout.ms`) before it reaches the spool | nothing on `quant-modeling`'s side |
   | the spool cannot be written | `qm_audit_dropped_total`, alert `qp-events-dropped` |
   | the event breaks the envelope | `qm.dlq.v1`, alert `qp-dlq-messages` |

   The first case shows on the other side. A package matters only once it is registered, and
   `quant-trading` records that through a transactional outbox, which a crash does not empty. The
   contract's query then gives that registration a `null` `promoted_at`. It is a question to ask, not a
   proof of loss. The other causes:
   - the event still waits in the API's spool;
   - the registration is older than this event type, or its package did not come from the site;
   - the promotion's month expired after 12 months, while a `trading.*` event keeps the registration's
     month for 60;
   - the registration is dated just before its grant, because two clocks disagree.

   The producer can close the gap without waiting for Kafka: write this event to its spool first,
   which it already republishes every 30 s.

**Order of deployment**: this change first (`topics-init` creates the topic at the next `deploy.sh`,
the sink subscribes at its next metadata refresh), then the producer. The other way round loses
nothing: the events wait in the spool until the topic exists, as in ADR-019.

**Rejected.**
- *`backtest.promotion` on `qm.audit.backtest.v1`*, as the issue suggests. The choice is close. It would
  work today with no change at all here: the only consumer of that topic is `audit-sink`,
  `data-quality` has an explicit list without it, and the API reads the database by type. It would save
  one line and the order of deployment. Against it: a topic is one schema, so one registry subject
  (contract §5), and ADR-019 refused to mix subjects once already. That argument is about the future.
  Payloads are JSON today, and `trading.strategy` already carries two shapes of `event` on one topic,
  though under one type. What decides is the cost of being wrong: an unneeded topic costs nothing, and
  a type moved to its own topic later leaves its history on two.
- *A `trading.*` type*: that domain is `quant-trading`'s (ADR-020 §2), and nothing trades yet.
- *Key `family_id`*: the same order, since a family has one account, and a special case in the
  producer's router.
- *Only the promotions granted*: a refusal is evidence too. A strategy refused five times and granted
  the sixth is what a reviewer wants to see.
- *`report_sha256` on a refusal*: the report exists, but nobody receives it, and the join would need one
  more condition to be right.
- *No package until Kafka acknowledges*: the platform would become a point of failure for the site.
- *A view, an alert or a dashboard on registrations without a promotion*: nobody asked for one. The query
  is in the contract, and a test runs it.
- *A retention policy of 60 months for this type*, to match the registration's. It would hold every
  monthly partition with a promotion, everyone's events included. It would matter only for a promotion
  made in a month without any `trading.*` event. It can still be added before the first one expires.

**Learning note.** Two systems that each keep their own record of the same hand-over can be
*reconciled*: what one lost, the other shows. That is how a desk finds a missing trade, by comparing its
book with the broker's, and not by making either system wait for the other. The price is a key that both
sides copy without touching. A digest that each side computes for itself is not such a key, unless both
hash the same bytes.

---

## ADR-025 — Kafka's clients are not authenticated: the internal network is trusted

**Status: accepted** by the maintainer on 2026-12-26 (option 1 of issue #31), authentication being put
off, not refused. Closes issue #31. Nothing changes in the running platform: this writes down what was
already true and never decided.

**Context.** Kafka's two client listeners are `PLAINTEXT`, without authentication or ACL: `kafka:9092`
for the containers of `dataplatform` (and of this project's private network), `127.0.0.1:9094` for the
host. ADR-014 §6 made the same choice for the schema registry; for Kafka it was never written.

**Decision.** Every container on `dataplatform` and every process on the host is trusted. What protects
Kafka is the perimeter: no port published outside `127.0.0.1`, which `scripts/check_compose.py`
enforces on this repository's compose file, and the choice of who joins `dataplatform`.

**What follows, to be read before relying on the audit trail.** Any of these clients can:

- write any event to any topic, under any `producer.service` and any `username`. The sink checks the
  envelope's shape, not its author;
- read every topic, hashed IPs and usernames included;
- change or delete topics and consumer offsets, since there is no ACL on administration either.

So the audit trail is evidence against mistakes, and against a change made **after** storage (the hash
chain of ADR-015, the append-only roles). It is not evidence of **who** sent an event, nor against
someone who already runs code on this server. Principle 2 of CLAUDE.md still holds: a compromised API
can add events, false ones included, and cannot rewrite those already stored. The trial ledger check has
the limit that ADR-023 states: whoever can write to Kafka can cover a cut with a false statement.

**Joining `dataplatform` is therefore a grant of trust.** A container that runs code nobody here has
read, or that answers the Internet without needing Kafka, does not join it.

**What reopens this decision**, any one of them:

- a client outside this server, or a port published outside `127.0.0.1`;
- a container on `dataplatform` that runs arbitrary code from outside (third-party plugins, uploaded
  programs). The payoff scripts that `quant-modeling` prices for its visitors are not that: its own
  parser reads them in a language that has no network access. A flaw in that parser would be;
- a second person with an account on the server;
- a use of the trail where the author must be proven: real orders in `quant-trading` (its lot T7), or an
  auditor other than the maintainer.

**Rejected for now.**
- *SASL/SCRAM and one ACL per producer* (option 2): the right answer when one of the cases above
  happens, and exercise 3 of the lab (`scripts/lab_sasl.sh`) has already shown the rules needed,
  including that the sink must write to the DLQ. Every producer and consumer needs a credential at the
  same time, across several repositories, and on this server those credentials would sit in `.env` files
  that a process of the same user can read: little gained today.
- *A network per producer* (option 3): limits who reaches Kafka, not what they claim once there, and
  does nothing for the host.
- *Events signed by the producer* (option 4): the only one that proves the author after storage. It
  changes the envelope of every producer and needs key rotation; to be weighed again with option 2 for
  real orders.

**Learning note.** Authentication says who is speaking, authorisation what they may do, and integrity
that nothing changed since. The hash chain gives the third only. A desk runs Kafka with the first two
because dozens of teams share the cluster; here one person owns every client, so the boundary that
counts is the server's own.

---

## ADR-026 — Topic for `frtb.capital`, quant-modeling's market risk capital

Closes issue #36 (counterpart of HadrienT/quant-modeling#816, producer PR
HadrienT/quant-modeling#906).

**Context.** The `quant-modeling` API computes the market risk capital of a trial portfolio under
five rule sets (Basel, the EU, its relief, the UK, the US) and records each run, so that it can be
replayed. The event type has no topic.

**Decision.** One topic, as in ADR-019, declared in `topics/topics.yml` and `docs/contract.md` §2:

| Topic | Type | Key | Partitions | Retention |
|---|---|---|---|---|
| `qm.audit.frtb.v1` | `frtb.capital` | `username` (or `anon:<ip hash>`) | 3 | 90 d |

1. **The payload belongs to the producer** (contract §5): the request with its day, the date and hash
   of each market input, the charges under each text and the code builds. No market value and no
   position of a user: the portfolios are written in the producer's code.
2. **No sink change**: the subscription by regex of `audit-sink` covers the name. `data-quality`
   keeps its explicit list.
3. **Order of deployment**: this first, then the producer. Kafka does not create topics by itself, and
   until this one exists the producer's events wait in its spool, retried every 30 s; none is lost.

**Rejected.** *Sharing `qm.audit.valuation.v1` or `qm.audit.xva.v1`*: one topic would carry two payload
schemas, for the reason given in ADR-019.

## ADR-027 — A longer retention keeps its own rows, not the whole month

Amends ADR-020 §4. Asked by the maintainer on 2026-12-31.

**Context.** ADR-020 keeps `trading.*` 60 months by holding the monthly partition that contains it,
other types included. `quant-trading` writes on every trading day, so every month was going to be
held: the usernames, hashed IPs and requests of the site's visitors would have stayed 60 months for a
reason that has nothing to do with them. The GDPR asks that personal data be kept no longer than their
purpose needs (art. 5(1)(e)), and the CNIL's recommendation on logging gives six months to one year as
the usual range. No partition has reached the 12 months yet: the first does in autumn 2027.

**Decision.** Past the global window, `audit.trim_held_partitions()` (migration `0009`) replaces a held
partition by one with only the rows of the policies still running: copy, detach, drop the old one
whole, attach the new one on the same range, in one transaction. The nightly maintenance runs it before
the drop of expired partitions. `AUDIT_DRY_RUN=1` shows what it would do.

- There is still no `DELETE` and no `UPDATE`, and the append-only trigger is never disabled.
- The hash chain holds: rows keep their chain columns, and a chain follows one topic, which carries one
  domain.
- `audit.events` is locked while a month is copied, once per month of data. The sink waits, and Kafka
  keeps its events.
- The nightly dumps taken before keep the removed rows until they expire themselves.

**Consequence.** quant-modeling's privacy page and account export say "12 to 60 months": they change once
this is deployed (issue there).

**Rejected.** *Sub-partitioning each month by type*: `type` would have to join the primary key, the sink's
idempotence would rest on it, and every existing partition would have to be rebuilt. *A second table for
trading events*: every view, alert and dashboard would have to read both. *12 months for everything*: it
loses the five-year practice that ADR-020 adopted on purpose.
