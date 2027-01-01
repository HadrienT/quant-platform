# Runbook — quant-platform

Exploitation de la plateforme (Kafka, base d'audit, télémétrie) sur le serveur.
Ce document s'étoffe lot après lot : chaque section indique le lot qui la rend
vraie. Quelqu'un qui n'a jamais vu le dépôt doit pouvoir démarrer la plateforme
**à froid** en suivant §2.

## 1. Le modèle : deux dossiers, un seul dépôt

| Dossier | Rôle | Ce qu'on y fait |
|---|---|---|
| `~/quant-platform` | **Développement** : branches, commits, PR. Les sessions Claude travaillent ici. | tout le dev |
| `~/quant-platform-prod` | **La plateforme en ligne.** Toujours sur `main`. | `./scripts/deploy.sh`, et rien d'autre |

Les deux dossiers partagent **le même dépôt git** (mécanisme `git worktree`) : un
worktree est un second dossier de travail attaché au même historique, chacun sur
une branche différente. Le dossier de prod reste sur `main` et ne sert qu'à
déployer ; on n'y édite ni n'y commite jamais. Une même branche ne pouvant être
extraite que dans un seul dossier, le dossier de développement travaille sur des
branches de lot (`wp/NN-…`), jamais sur `main`.

**Redéployer l'API ne redémarre pas la plateforme, et inversement.** Un merge dans
`main` ne change rien en ligne tant que `deploy.sh` n'est pas lancé.

```bash
git worktree list          # doit montrer les deux dossiers
```

## 2. Démarrage à froid

Prérequis : Docker + Compose v2, `git`, `openssl`.

```bash
git clone <url-du-dépôt> ~/quant-platform          # dev (ou le dépôt existe déjà)
cd ~/quant-platform
git worktree add ~/quant-platform-prod main         # crée le dossier de prod, sur main
cd ~/quant-platform-prod
./scripts/init_env.sh                               # crée .env avec des secrets aléatoires
./scripts/deploy.sh                                 # réseau, build, up, attend « healthy »
```

- `init_env.sh` refuse d'écraser un `.env` existant. **`.env` n'est nulle part dans
  git** : garder une copie hors du dépôt (`cp .env ~/quant-platform-env.bak`). Le
  perdre n'est pas fatal pour les données (elles sont dans les volumes) mais les
  mots de passe de la base d'audit ne se retrouvent pas.
- `deploy.sh` crée le réseau externe `dataplatform` s'il manque, puis
  `docker compose up -d --wait` : il ne rend la main que lorsque chaque service est
  sain et chaque tâche ponctuelle (création des topics, migrations) terminée.
- Relancer `deploy.sh` est sans danger : sans changement, rien ne bouge.

## 3. Déployer un changement

```bash
cd ~/quant-platform          # dev : branche wp/…, commits, PR, merge dans main
cd ~/quant-platform-prod && ./scripts/deploy.sh
```

`deploy.sh` fait `git pull --ff-only` s'il existe un dépôt distant joignable (non
fatal hors ligne), puis reconstruit et relance. Tant qu'aucun dépôt distant n'est
configuré, la mise à jour de `main` se fait à la main depuis le dossier de prod :
`git merge --ff-only wp/NN-…` (avance `main` sans créer de commit de fusion ; refuse
de s'exécuter si ce n'est pas un simple avancement, donc réversible et sans risque).

## 4. Démarrage au boot (systemd)

```bash
sudo cp deploy/quant-platform.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now quant-platform.service
```

L'unité impose l'**ordre** : la plateforme démarre **avant** l'API
(`Before=quant-modeling.service`), mais l'API ne *dépend* pas d'elle : si la
plateforme échoue ou traîne (au plus 5 minutes), l'API démarre quand même et
utilise son spool local. Rien ici ne doit devenir un point de défaillance du site.

**Not installed today, and not needed for the boot**: every service carries
`restart: unless-stopped`, so dockerd restarts the platform at boot on its own. The unit
is belt-and-braces. It has no `ExecStop` (issue #5): a `docker compose down` at shutdown
would delete the containers and leave dockerd nothing to restart. It uses `Wants=docker`
with a bounded `Restart=on-failure`, so a failed first start of docker is retried instead
of leaving the unit "dependency failed".

**To stop the platform on purpose** (from `~/quant-platform-prod`): `docker compose stop`
keeps the containers, and they come back at the next boot. `docker compose down` deletes
them: nothing restarts at boot until the next `deploy.sh`. The site keeps running in both
cases (the API spools).

## 5. Base d'audit : sauvegarde, restauration, partitions (lot 02)

**Sauvegarde.** `scripts/backup_audit.sh [DEST]` fait un `pg_dump` (format custom)
vers `~/backups/quant-platform` (ou `$BACKUP_DEST`), vérifie que le fichier est
lisible avant d'élaguer, et garde les 14 derniers. Le timer systemd
`deploy/quant-platform-backup.timer` le lance chaque nuit à 03:15 (installation :
en-tête de `deploy/quant-platform-backup.service`). **Mettre `BACKUP_DEST` hors de la
machine** (NAS, disque USB, cible rclone) : une sauvegarde sur le même disque ne
protège pas d'une perte de disque.

**Installing both timers** (once, needs root; issue #33). Deploy first, so that the alerts
and the directory they read exist, then read what retention would drop:

```bash
cd ~/quant-platform-prod && ./scripts/deploy.sh &&
  AUDIT_DRY_RUN=1 docker compose run --rm -T audit-migrate maintain </dev/null
```

If the last line, `partitions dropped (dry_run=true):`, names nothing you want to keep, install.
To write the dumps to another disk, say so first:
`echo 'BACKUP_DEST=/mnt/…' | sudo tee /etc/quant-platform-backup.conf`. Each step runs only if the one
before succeeded: a backup exists before anything is dropped, and the timers start last.

```bash
cd ~/quant-platform-prod &&
  sudo cp deploy/quant-platform-{backup,maintenance}.{service,timer} /etc/systemd/system/ &&
  sudo systemctl daemon-reload &&
  sudo systemctl start quant-platform-backup.service &&
  sudo systemctl start quant-platform-maintenance.service &&
  sudo systemctl enable --now quant-platform-backup.timer quant-platform-maintenance.timer
```

Then check:

```bash
systemctl list-timers 'quant-platform-*'   # two lines, with their next run
ls -lh ~/backups/quant-platform            # one audit-*.dump, one registry-*.zip
```

(Paste one block at a time. `docker compose run`, without `</dev/null`, and `sudo` read the terminal:
they swallow the commands pasted after them, which then never run.)

To undo: `sudo systemctl disable --now` on the same two timers.

**After a change of a unit file**, a deployment does not update the server's copy: run the `cp` and the
`daemon-reload` above again. The backup writes at the lowest disk priority (`IOSchedulingClass=idle`),
so that it never holds up the site; Postgres's own reads keep theirs.

**Alerts "Audit backup late…" and "Audit maintenance late…"**: no recorded success of the unit for
26 hours, or none ever. Each unit writes the time of its last success to `run/textfile/`
(`scripts/record_task.sh`), which node-exporter serves. They fire from the first deployment until
the timers have run once. A backup or a maintenance run by hand, outside its unit, does not count: the
alert is about the timer. They do not check the content of a dump, nor the registry export.

**Vérifier une sauvegarde** (la seule preuve qu'elle sert) :

```bash
scripts/restore_audit.sh ~/backups/quant-platform/audit-<date>.dump   # → base qm_audit_restore
docker compose exec -T qm-audit psql -U qm_admin -d qm_audit_restore -c 'select count(*) from audit.events' </dev/null
docker compose exec -T qm-audit psql -U qm_admin -d postgres -c 'drop database qm_audit_restore' </dev/null
```

Le script **refuse** de restaurer sur `qm_audit` (la base vivante).

**Remplacer la base vivante après un sinistre** (procédure manuelle, à froid) :
`docker compose stop audit-sink` → restaurer dans `qm_audit_restore` comme ci-dessus →
`docker compose exec qm-audit psql -U qm_admin -d postgres -c 'ALTER DATABASE qm_audit
RENAME TO qm_audit_old' -c 'ALTER DATABASE qm_audit_restore RENAME TO qm_audit'` →
`docker compose up -d audit-sink`. Les événements postérieurs à la sauvegarde sont
rejoués depuis Kafka si l'offset du groupe est resté en arrière (`kafka-consumer-groups
--reset-offsets`, voir `scripts/audit_e2e.sh` scénario 5) et dans la limite de la
rétention Kafka (90 jours) ; l'insertion étant idempotente, rejouer trop loin est sans danger.

**Migrations.** `docker compose run --rm audit-migrate` applique `migrations/*.sql`
dans l'ordre (à chaque `up`). Chaque fichier est enregistré avec son `sha256` ; **modifier
une migration déjà appliquée est refusé** : ajouter un nouveau fichier.

**Partitions.** `audit.events` est partitionnée par mois. La maintenance
(`docker compose run --rm audit-migrate maintain`, timer
`quant-platform-maintenance.timer` à 02:40) crée de 3 mois en arrière à 3 mois en avant, et
**détache puis supprime** les partitions entièrement au-delà de `AUDIT_RETENTION_MONTHS`
(12 par défaut). Aperçu sans rien supprimer : `AUDIT_DRY_RUN=1 docker compose run --rm
audit-migrate maintain`. Limite connue : la rétention porte sur des mois entiers, tous types
confondus (ADR-011 §5).
A month that holds `trading.*` events is kept 60 months, with those rows only (migrations `0007`
and `0009`, ADR-027). The maintenance prints `partitions trimmed: <name> (N rows out, M kept)` the
night it removes the others, then `partition held: <name> (trading.%, until <date>)` every night.
The policies are in `audit.retention_policy`; changing one is a new migration.

Si un avertissement dit qu'une partition ne peut pas être créée parce que `DEFAULT` contient
déjà ses événements : `SELECT * FROM audit.v_default_partition_events`. Un événement daté
d'un mois lointain (horloge du producteur déréglée) en est la cause. La réparation (déplacer
ces lignes) est une intervention **manuelle et relue**, pas un `DELETE` : l'événement reste
valable, seule sa partition change.

**Intégrité (chaîne de hachage).** `python3 scripts/verify_chain.py [topic]` recalcule la chaîne de
chaque partition Kafka et signale le premier offset rompu (code de sortie 1 si une rupture existe).
À lancer après toute intervention manuelle sur la base, et périodiquement. Elle prouve la
**cohérence** (une ligne modifiée ou retirée au milieu est vue), pas la **complétude** (des lignes
retirées à la toute fin ne le sont pas) : voir ADR-015.

**Mots de passe.** Ils sont posés à la **première** création du volume. Changer `.env`
ensuite ne change pas les rôles : `docker compose exec qm-audit psql -U qm_admin -d qm_audit -c
"ALTER ROLE audit_writer PASSWORD '…'"`, puis redémarrer le service concerné.

**Tests d'acceptation** (pile de dev lancée ; les lignes de test restent, la table est
append-only) : `scripts/crash_test.sh`, `scripts/test_privileges.sh`, `scripts/audit_e2e.sh`,
`scripts/test_migrations.sh` (base jetable, n'altère pas la pile).

## 6. Kafka (lot 01)

| Quoi | Comment |
|---|---|
| Créer / aligner les topics | automatique à chaque `up` (service `topics-init`) ; à la main : `docker compose run --rm topics-init` |
| Voir ce que fait `topics.sh` | il affiche `created`, `altered`, `REFUSED`, et `topics: changed=N` (0 = rien à faire) |
| Test de fumée | `scripts/smoke.sh` (produit, relit, compare ; vérifie aussi que l'auto-création est coupée) |
| Console AKHQ | `http://127.0.0.1:8181` — depuis Windows : `ssh -L 8181:127.0.0.1:8181 <serveur>` puis navigateur sur `localhost:8181` |
| Décrire les topics | `docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe` |
| Consommer à la main | `docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic qm.audit.valuation.v1 --from-beginning --max-messages 5` |

- Kafka n'a **qu'un broker, facteur de réplication 1 : pas de haute disponibilité**
  (ADR-008). Si le volume `kafka-data` est perdu, les messages non encore lus par le
  puits sont perdus ; ce qui est déjà en base d'audit reste.
- Un topic ne peut pas voir son nombre de partitions **réduit**. Si `topics-init`
  affiche `REFUSED`, c'est que le fichier demande moins de partitions que le broker :
  créer un topic `…v<N+1>` (règle du contrat) plutôt que de modifier l'existant.
- Depuis l'hôte, un client Kafka se connecte sur `127.0.0.1:9094` (listener
  `EXTERNAL`) ; depuis un conteneur du réseau `dataplatform`, sur `kafka:9092`.

### Kafka stalls and restarts

- **The machine pauses, not Kafka.** On 2027-01-01 at 19:49 UTC, while a site image compiled its
  C++, memory pressure and swapping kept the broker from getting a heartbeat accepted for 9 s: its
  own controller fenced it, and every consumer group unloaded (issue #45). The bound is now 30 s
  (`KAFKA_BROKER_SESSION_TIMEOUT_MS`). In `docker logs kafka`: `Unable to send a heartbeat`,
  `Scheduling unloading of metadata`; in the container's `controller.log`: `Fencing broker 1`.
- **After a crash, `DUPLICATE_BROKER_REGISTRATION` for up to 30 s is normal**: the broker waits for
  the session of its previous life to expire, then starts by itself. Measured on a local
  4.1.1: 3 s to come back after a clean stop, 32 s after a `kill -9`.
- The healthcheck (`scripts/kafka_health.sh`) sends one ApiVersions request and waits 5 s for the
  reply; `docker exec kafka bash /opt/health/kafka_health.sh; echo $?` runs it by hand.

### audit-sink stuck (alerts "Audit sink lag" / "Audit sink stalled")

Incident of 2026-10-20 (issue #9): the broker stalled for a few minutes, dropped every
consumer group member, and the two librdkafka consumers never rejoined. Nothing reached
the audit database for a month.

Since then, a consumer that holds **no partition for 120 s** exits with code 3 and
Docker restarts it (`qp_common/watchdog.py`); its healthcheck is `unhealthy` while it
holds none.

Incident of 2027-01-01: the broker stalled again and the sink stopped **inside** a call
to Kafka, most likely the synchronous offset commit. The check above runs in the same
loop, so it never ran, and the container stayed `healthy`. Since then, a second watchdog
runs in its own thread: a loop that gives no sign of life for **180 s**
(`SINK_MAX_STALLED_S`, `DQ_MAX_STALLED_S`) prints the stack of every thread, then the
process exits with code 4 and Docker restarts it. The healthcheck turns `unhealthy` once
the loop has been silent for 90 s. If the alert still fires:

| Check | Command |
|---|---|
| Is the group alive, and what is its lag? | `docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group audit-sink` |
| What did the sink last do? | `docker logs --tail 20 audit-sink` (look for `partitions revoked`, `consumer stuck`, `consume loop stalled`, `transient db failure`) |
| Restart it by hand | `docker restart audit-sink` — always safe: offsets are committed after the database, so it re-reads at worst one batch, and the insert is idempotent (`event_id`) |

- `Group audit-sink not found` = the group has been empty for longer than the offset
  retention (7 days): its committed offsets are gone. With `auto.offset.reset: earliest`
  the sink re-reads everything still on the topics; duplicates are absorbed.
- **The clock is the topic retention** (`topics/topics.yml`): `qm.http.access.v1`
  keeps 14 days, `qm.assistant.chat.v1` 30 days, the audit topics 90 days. Beyond that,
  unread events are lost. Compare `kafka-get-offsets.sh --time -2` (oldest kept) with
  `max(src_offset)` per partition in `audit.events` to measure a gap.
- The same applies to `data-quality` (group `data-quality`, `DQ_MAX_UNASSIGNED_S`).

## 7. Télémétrie et Grafana (lot 03)

Deux chemins parallèles (ADR-004) : les événements d'audit vont dans Kafka, la
télémétrie passe par le **Collector OTel** — l'API lui parle en OTLP sur
`otel-collector:4317` (réseau `dataplatform`) et le Collector la répartit vers
Prometheus (métriques), Loki (logs) et Tempo (traces). Les logs des conteneurs sont lus
directement par le Collector.

| Quoi | Où |
|---|---|
| Grafana | `http://127.0.0.1:3100` (utilisateur `admin`, mot de passe `GRAFANA_ADMIN_PASSWORD` du `.env`) ; depuis Windows : `ssh -L 3100:127.0.0.1:3100 <serveur>` |
| Prometheus / Loki (debug) | `127.0.0.1:9091` / `127.0.0.1:3101` |
| OTLP/HTTP du Collector (tests depuis l'hôte) | `127.0.0.1:4318` |
| Tableaux de bord | dossier *Dashboards* : API, Pricing, Kafka, Sécurité — **définis dans `grafana/dashboards/*.json`** |

**Rien ne se règle à la main dans Grafana.** Les sources de données et les tableaux de
bord sont provisionnés depuis des fichiers et l'interface ne peut pas les écraser. Pour
modifier un tableau de bord : le changer dans l'interface *pour essayer*, puis *Export →
Save to file* et remplacer le JSON dans `grafana/dashboards/`, puis commiter. Un tableau
de bord créé à la main et non rapatrié disparaît au prochain `down -v`.

**Un projet qui rejoint la plateforme** (l'API) : rejoindre le réseau `dataplatform`,
envoyer l'OTLP à `otel-collector:4317` (gRPC) ou `:4318` (HTTP), et mettre dans son compose
`logging: {driver: json-file, options: {labels: "service.name,com.docker.compose.service"}}`
pour que ses logs portent un `service_name`. Si le nom du service compose n'est pas celui
de ses traces (`OTEL_SERVICE_NAME`), poser aussi sur le conteneur le label
`service.name: <même nom que les traces>` : il prime, et le lien trace → logs de Grafana
retrouve les lignes (ADR-016).

**Règle de cardinalité.** Jamais un ticker, un utilisateur, un `request_id` ou une IP
comme étiquette : le Collector les supprime des métriques, et
`scripts/check_labels.sh` le vérifie. Ces valeurs vivent dans les événements d'audit et
les traces.

**Tests** (pile lancée) : `scripts/telemetry_e2e.sh` (OTLP → les trois backends,
suppression des étiquettes interdites, retard du sink qui monte puis retombe),
`scripts/check_labels.sh`, `python3 scripts/check_dashboards.py` (rejoue chaque requête
des tableaux de bord). `scripts/measure_memory.sh` relève la mémoire réelle sous charge.

### Exposer Grafana sur Internet (action manuelle — à faire seulement si tu le veux)

**Rien n'est exposé tant que tu n'as pas fait ces étapes**, et Grafana reste lié à
`127.0.0.1`. Le tunnel Cloudflare existant est géré dans le tableau de bord Cloudflare,
donc c'est à toi de le faire :

1. Cloudflare Zero Trust → *Networks → Tunnels* → ton tunnel → *Public Hostname* → **Add**.
   Nom d'hôte : par exemple `grafana.tramonihadrien.com`. Service : `HTTP` et
   `grafana:3000` **si le conteneur `cloudflared` est sur le réseau `dataplatform`** (il
   faut alors aussi relier Grafana à ce réseau) ; sinon `http://host.docker.internal:3100`.
2. **Avant de sauvegarder l'étape 1** : Zero Trust → *Access → Applications → Add an
   application → Self-hosted*, même nom d'hôte, politique **Allow** limitée à ton adresse
   e-mail. Sans cette application Access, Grafana serait exposé avec pour seule défense
   son mot de passe.
3. Vérifier depuis un navigateur en navigation privée : on doit tomber sur l'écran de
   connexion Cloudflare Access, pas sur Grafana.

Ne jamais publier AKHQ (aucune authentification propre) ; pour le voir, utiliser le
tunnel SSH ci-dessus.

## 8. Qualité des données et alertes (lot 04)

**`data-quality`** est un second groupe de consommateurs (`data-quality`), indépendant du
puits (`audit-sink`) : chacun a ses propres offsets sur les mêmes topics, arrêter l'un ne
touche pas l'autre. Il expose `/metrics` (scruté par Prometheus) : replis par `kind`,
valorisations `clean`/`degraded` (au moins un input non `observed`), statut de chaque input,
et l'instant du dernier événement par source (un producteur muet = cette valeur ne bouge plus).

**Alertes** : `alerts/rules.yml` (8 règles, **chaque seuil justifié en commentaire**),
`alerts/contact-points.yml`, `alerts/policies.yml`, chargées par Grafana au démarrage. Pour
recalibrer un seuil : modifier le fichier, then merge into `main` and run `scripts/deploy.sh`
from `~/quant-platform-prod` — never in the interface.

**Notification channel: ntfy (ADR-017).** Grafana posts each alert to an ntfy topic on
`ntfy.sh`, which pushes it to every device subscribed to that topic (phone app, Windows
browser or app). Push title `🚨 [FIRING:1] <rule>` then `✅ [RESOLVED] <rule>`, body = the
rule's summary and description. With `NTFY_URL` empty (the development default), alerts
fire in Grafana (*Alerting → Alert rules*) but notify nobody.

Setting it up in production (once):

1. Generate a topic name; it is the only secret, so keep it long and random:
   `echo qp-alerts-$(openssl rand -hex 16)`
2. Subscribe to it on `ntfy.sh` in the ntfy app (Android/iOS) and/or at
   `https://ntfy.sh/app` in the Windows browser (allow its notifications).
3. In `~/quant-platform-prod/.env`: `NTFY_URL=https://ntfy.sh/<topic>` (this file is not in
   git, so editing it there is expected). Then `./scripts/deploy.sh`: Compose sees the
   new value and recreates Grafana only.
4. `scripts/ntfy_e2e.sh` from `~/quant-platform-prod`: a test push must arrive on your
   devices, and the script checks it on the topic.

To rotate a leaked topic: new name, resubscribe, steps 3 and 4. To silence alerts for a
while, mute the topic in the app; to stop them, empty `NTFY_URL` and redeploy.

### Trial ledger (alert `qp-trial-ledger`, ADR-023)

`quant-modeling` emits `backtest.trial` since 2026-12-24. The dashboard **Trial
ledger** (uid `qp-trial-ledger`) lists the findings; the same list in SQL is
`SELECT * FROM audit.v_trial_ledger_problems ORDER BY evidence_at DESC`. **Nothing is ever
corrected in the audit database**: a finding is closed by a new event, or it stays as the record of
what happened.

**The alert does not end by itself** (low priority, a reminder every 4 hours), because a ledger that
was rewritten and then used looks consistent again and is still wrong. What ends a finding is in
the last column below; `malformed_event` stops after 7 days. When a finding is understood and
nothing can close it, **mute it**:
Grafana, *Alerting → Silences → Create silence*, with the matchers
`alertname = Trial ledger and audit trail disagree`, `service = …` and `problem = …`, an end date, and
the explanation as the comment. A silence covers the whole kind for that ledger, **new findings
included**: note how many there were, give it an end (a month, not a year), and look at the
dashboard's "With evidence in the last 7 days" meanwhile. Silences live in Grafana's volume, not in
git: after a `down -v` the alert comes back, which is the safe side.

| `problem` | What was seen | What to do | What closes it |
|---|---|---|---|
| `missing_event` | rows with no event between two rows whose hashes do not link | Look at the producer's spool first (API dashboard, "Audit spool depth"): it may still hold them. If not, the event was lost: have `quant-modeling` send the row again (`reason: resent`). Its hash must link on both sides, so a changed row cannot pass for the lost one | the row sent again |
| `run_cites_unknown_row` | a `backtest.run` cites a row that no event states | The same. The next start of the API states the last row again, which is often the one | the row stated |
| `ledger_shrunk` | the ledger's last row is older than a row already stated | Rows were removed from the end, or the file was restored from an older backup. Compare with the backup of the data volume. At row 2 with a `missing_event`: the file was emptied or lost, and a new one started at row 1 | the right file put back, at its next statement; or new rows up to the missing one, but then `rewritten_row` or `broken_chain` stays |
| `rewritten_row` | one row, two contents | A row at or before this one was changed and the chain recomputed; or rows were lost in a restore and their numbers used again; or a second ledger speaks under the same name (volume recreated, development API on production's Kafka) | nothing: mute it |
| `broken_chain` | a row does not follow the row before it | Rows were removed or changed between the two, or lost in a restore | nothing: mute it |
| `ledger_altered` | the ledger's own `verify()` fails | A row was edited in place, or a stored series is damaged. The number is the first bad row (0: a stored series no row uses). Restore the file; deleting the damaged series closes the finding too, and hides the damage | the next statement where `verify()` passes |
| `wrong_family` | a run names a family that no event states for the row | A bug in the producer, or an edited row; also a run that cites a failed row, which states no family | nothing: mute it |
| `ledger_silent` | no statement for 48 hours | Nothing new can be found meanwhile. The API is down; or Kafka was, and the spool will be republished; or the ledger is empty and has no last row to state; or the API stopped stating it. For a service that is retired, nothing to do | the next statement; or 30 days without one, if the service sent no `http.access` for 48 hours |
| `malformed_event` | a `backtest.trial` event that breaks contract §7 | A bug in the producer | 7 days |

**After a legitimate restore that lost rows**, `rewritten_row` or `broken_chain` stays: mute it again
every month, until its events expire with their monthly partition (12 months, or 60).

A family's count of trials (the N of the deflated Sharpe ratio) is not to be trusted after a
`ledger_shrunk`, `rewritten_row`, `broken_chain` or `ledger_altered` until it is explained. The row named
is where the disagreement shows; the change can be in any row before it.
**Not seen at all**: a trial's stored returns deleted from the ledger, a family renamed or reopened by
an edit, and a cut covered by a false statement, which anyone who can write to Kafka can send. An
empty dashboard proves the ledger only as far as its statements are honest; when in doubt, compare
the file with the rows stated (ADR-023, "What it does not cover").

**Changer une configuration** (`prometheus/`, `loki/`, `tempo/`, `otel/`, `grafana/`,
`alerts/`, `akhq/`) : `deploy.sh` hache ces fichiers et recrée
**uniquement** les services dont la configuration a changé. Un simple `docker compose up -d`
ne le ferait pas : Docker ne voit pas qu'un fichier monté a changé.

**Tests** (pile lancée) : `scripts/dq_crash_test.sh`, `scripts/dq_independence_test.sh`,
`scripts/alert_e2e.sh` (≈ 8 min : provoque un repli, attend *firing* puis *normal*, et vérifie
que Grafana poste les notifications à un récepteur local jetable).
`scripts/ntfy_e2e.sh` (≈ 30 s): Grafana's real contact point sends a test alert to ntfy and
the script reads it back from the topic; with `NTFY_URL` empty (dev) or `--throwaway`, on a
random topic nobody follows.

**Mesure de fin de chantier** (avec `quant-modeling`) : `audit.v_fallbacks_daily` doit être
**vide** sur une semaine de trafic normal, une fois les replis retirés des anciens endpoints
(`vol_surface.py`, `local_vol_pricing.py`, `simulation.py`). Tant qu'elle ne l'est pas, le
tableau de bord *Pricing* montre l'écart restant.

## 9. Registre de schémas (lot 05)

Apicurio Registry (`schema-registry`), console et API sur `http://127.0.0.1:8082` (depuis
Windows : tunnel SSH `-L 8082:127.0.0.1:8082`). Compatibilité globale **`BACKWARD`**, posée à
chaque `up` par `registry-init`. Format des messages et règles d'évolution : `docs/contract.md` §5.

- **État** : dans le topic Kafka `kafkasql-journal` (rétention illimitée). **Ne jamais le
  supprimer ni réduire sa rétention** : chaque message Avro contient l'identifiant d'un schéma
  que seul ce journal connaît. `docker compose down` (sans `-v`) et les redémarrages le
  conservent ; `down -v` le détruit — les schémas se ré-enregistrent depuis les producteurs,
  mais avec de **nouveaux identifiants**, donc les anciens messages Avro encore dans Kafka
  deviennent illisibles (le sink les envoie en DLQ). La base d'audit, elle, n'est pas touchée.
- **Sauvegarde** : `scripts/backup_registry.sh` (export zip de tous les schémas), lancé avec
  la sauvegarde d'audit. Restauration : console → *Import* du zip, ou
  `POST /apis/registry/v3/admin/import`.
- **Si le registre est en panne** : les messages JSON continuent de passer ; les messages Avro
  dont le schéma n'est pas déjà en cache attendent (le sink réessaie, le retard augmente, rien
  n'est perdu ni mis en DLQ). Le relancer suffit.
- **Un producteur reçoit un 409** en enregistrant son schéma : le message nomme le champ fautif.
  Ajouter le champ avec une valeur par défaut, ou créer un topic `…v2`.

**Test** (pile lancée) : `.venv/bin/python scripts/registry_test.py` (enregistrement, évolution,
schéma incompatible refusé, taille JSON/Avro, survie au redémarrage, panne du registre).

## 10. Laboratoire d'exercices (lot 06)

`docker-compose.lab.yml` est un **projet Compose distinct** (`quant-platform-lab`) : ses propres
volumes, son propre réseau, aucun port publié, **jamais** relié à `dataplatform`. Les exercices y
tuent des brokers et réécrivent des offsets ; ils ne touchent pas la plateforme.

```bash
scripts/lab_up.sh              # grappe de 3 brokers (vérifie d'abord l'isolation, refuse sinon)
scripts/lab_up.sh replay       # + sink et Postgres jetables (rejeu à grande échelle)
scripts/lab_down.sh            # détruit conteneurs, volumes et réseau, et VÉRIFIE qu'il ne reste rien
```

Les exercices et leurs **observations réelles** sont dans [`exercices.md`](exercices.md) (partie B).
Le lab consomme ≈ 2 Go de RAM quand il tourne avec la grappe ; le détruire dès qu'on a fini.

## 11. Vérifier la santé

**quant-trading supervision** (issue #17, ADR-021): Trading dashboard (uid `qt-trading`),
rules of the `quant-trading` group. Notifications go to the same ntfy topic at two
priorities: **4** (sound) for what pages (catalog `page: yes`), **2** (silent) for the rest
(`page="no"`, contact point `quant-platform-low`). An exercise arrives as `DRILL: …`.

- The metrics come from `node-exporter`, which reads `QT_TEXTFILE_DIR` read-only. If that
  directory did not exist at the first `deploy.sh`, Docker created it owned by root; then
  quant-trading's install must give it to its user:
  `sudo install -d -o qt -g qt /var/lib/node_exporter/textfile_collector`.
- "quant-trading metrics are stale": the `qt-metrics` timer stopped (or the file is
  unreadable). Until it is fixed, "unknown order" and "outbox" alerts read old values.
- A new paging alert in quant-trading's catalog is added to the list of `qt-paging-alert`.

**Server status dashboard** (Grafana, uid `qp-server-status`, issue #5): one tile per probe,
from `blackbox` (every 30 s):

| Probe | Target | Tier |
|---|---|---|
| `site-public` | `https://tramonihadrien.com/health`: DNS, Cloudflare, tunnel, API | critical |
| `api-internal` | `quant-modeling:8080/health` on `dataplatform` | critical |
| `market-db` | `data-ingest-postgres:5432`, TCP connect | critical |
| `deribit-boards` | `deribit-recorder:8080/health/boards` (data-ingest): an option board in the last 15 minutes | recorder |
| `deribit-trades` | `deribit-recorder:8080/health/trades` (data-ingest): the trades are up to date | recorder |
| `capture-feed` | `order-book-capture:8080/health/feed` (data-ingest): an order book event in the last 3 minutes | recorder |
| `capture-day` | `order-book-capture:8080/health/day` (data-ingest): today lacks less than 5 minutes. Down until midnight UTC once it does, with a reminder every 4 hours, even if the recording is back | recorder |

Alert `qp-probe-critical` fires after 2 minutes down and go to ntfy
(§8). Alert `qp-recorder-late` does the same after 5 minutes for the tier `recorder`, at low
priority (`page: 'no'`): the site does not need them, but what they miss is lost. Reading it: `site-public` down with `api-internal` up means the tunnel or Cloudflare;
both down means the API. Adding a probe is an edit of `prometheus/prometheus.yml` (jobs
`probe-*`), not of the dashboard. **Known limit**: if the platform itself is down, this
board is down with it; then `scripts/status.sh` in `quant-modeling` is the fallback.
The local LLM (`llama-server`, AgenticEnv) is not probed: it is no longer used. Uptime Kuma was rejected: it is configured by hand in its UI (principle 7) and would
duplicate the Grafana alerts.

```bash
./scripts/make.sh                        # (dev) lint + validation + tests
docker compose ps                        # état des services
docker stats --no-stream                 # mémoire réelle vs plafonds
```
