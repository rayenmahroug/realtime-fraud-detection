# 🛡️ Plateforme Big Data de détection de fraude bancaire en temps réel

![CI](https://github.com/<ton-user>/fraud-detection-bigdata/actions/workflows/ci.yml/badge.svg)

Plateforme **Lakehouse** de bout en bout : ingestion Kafka, détection en streaming (règles + ML) avec Spark,
stockage Delta Lake (Bronze/Silver/Gold) sur MinIO, orchestration Airflow, MLOps avec MLflow, serving
Redis/FastAPI, monitoring Prometheus/Grafana — et un **agent d'investigation + chatbot** pour les analystes.

> 📸 *Ajoute ici le schéma d'architecture et un GIF de démo (Grafana + chatbot).*

## Architecture

```
Générateur Python ──► Kafka (transactions) ──► Spark Structured Streaming
                                                 │  Bronze (Delta, brut, idempotent)
                                                 │  DLQ  (topic transactions.dlq)
                                                 │  Silver (Delta, MERGE) = features + règles + score ML
                                                 ├──► topic alerts ─┐
                                                 └──► topic scores ─┤
                                                                    ▼
                                           alert-sink ──► Redis (serving) + Elasticsearch
                                                                    │
                                    ┌───────────────────────────────┤
                                    ▼                               ▼
                          FastAPI /score /alerts            Agent d'investigation (outils lecture seule)
                                                                    ▼
                                                           Chatbot Streamlit

Airflow (quotidien) : Great Expectations ► Silver→Gold ► profils→Redis ► OPTIMIZE/VACUUM
Airflow (hebdo)     : entraînement XGBoost ► MLflow ► promotion du « champion » si meilleur AUC-PR
Prometheus + Grafana : débit, latence de bout en bout, durée des micro-batchs, DLQ
```

## Démarrage rapide

Prérequis : Docker + Docker Compose, **16 Go de RAM recommandés** pour tout lancer (sinon, utiliser les profils).

```bash
make env                 # crée .env (change les mots de passe !)
make up-streaming        # Kafka + MinIO + Postgres + générateur + Spark streaming
make up-serving          # + Redis, API, agent, chatbot
make up-ml               # + MLflow, Airflow
make up-monitoring       # + Prometheus, Grafana
make up                  # ou tout d'un coup
make demo                # affiche les URLs
```

| Service | URL |
|---|---|
| Chatbot | http://localhost:8501 |
| API (Swagger) | http://localhost:8000/docs |
| Grafana | http://localhost:3000 |
| MLflow | http://localhost:5000 |
| Airflow | http://localhost:8080 |
| MinIO | http://localhost:9001 |

**Premier entraînement du modèle** (après quelques minutes de données) :
1. Dans Airflow, lancer `fraud_daily_batch` (crée les tables Gold), puis `fraud_model_retrain`.
2. Mettre `MODEL_URI=models:/fraud-model@champion` dans `.env`, puis `docker compose --profile all up -d spark-streaming api`.
Sans modèle, la plateforme fonctionne en **mode règles seules**.

## Ce qui est détecté

| Règle | Logique |
|---|---|
| `HIGH_AMOUNT` | montant ≥ 8× la moyenne du client **et** ≥ 300 |
| `HIGH_VELOCITY` | > 5 transactions en 5 min pour un client |
| `IMPOSSIBLE_TRAVEL` | > 1000 km parcourus à > 900 km/h entre deux paiements |
| Score ML | XGBoost ; score final = `max(règles, ML)` (une règle forte n'est jamais diluée) |

Les règles temporelles utilisent l'**historique Silver des 10 dernières minutes**, donc elles restent correctes
d'un micro-batch à l'autre. La logique Spark (streaming) et la logique pandas (API) sont vérifiées **identiques**
par un test automatique (`tests/test_spark_features.py`).

## Agent et chatbot

- **Outils (lecture seule)** : statistiques, alertes récentes, détail d'une alerte, profil client, `recommend_action`.
- **`recommend_action` n'exécute rien** : elle produit une recommandation `pending_human_approval`
  (*human-in-the-loop*). L'agent ne peut ni bloquer une carte ni modifier une donnée.
- **Deux modes** : `LLM_PROVIDER=none` (routeur d'intentions par règles, aucune clé, utilisé pour la démo et les tests)
  ou `LLM_PROVIDER=anthropic` + `ANTHROPIC_API_KEY` (raisonnement multi-étapes avec appels d'outils). En cas d'erreur
  du LLM, l'agent se replie automatiquement sur le mode règles.
- **Sécurité** : le prompt système traite les contenus renvoyés par les outils comme des **données non fiables**
  (défense contre l'injection de prompt) ; la réponse doit s'appuyer uniquement sur les résultats des outils.

Exemples : « dernières alertes », « détail de la transaction `<uuid>` », « profil du client C000123 »,
« alertes avec score > 0.8 ».

## Choix techniques

| Choix | Pourquoi | Alternative écartée |
|---|---|---|
| **Delta Lake** | ACID, `MERGE` (dédoublonnage), time travel, évolution de schéma | Parquet seul : pas de transactions ni de MERGE |
| **Kafka** | Journal rejouable, partitionné par client (ordre garanti par client) | RabbitMQ : pas de relecture historique |
| **Spark** | Un seul moteur pour streaming + batch + ML | Flink : plus fin en streaming pur, mais deux stacks à maintenir |
| **MinIO** | API S3 en local, même code qu'en cloud | HDFS : plus lourd à opérer |
| **Redis** | Lecture < 1 ms des scores / profils | Cassandra : surdimensionné ici |
| **XGBoost + `scale_pos_weight`** | Données tabulaires déséquilibrées | Deep learning : inutile sur ces features |

## Fiabilité et qualité

- **Idempotence** : écriture Bronze via `txnAppId/txnVersion` ; Silver via `MERGE` sur `transaction_id`.
  Vers Kafka : *at-least-once*, `alert-sink` dédoublonne (`SET NX`).
- **Dead Letter Queue** : messages invalides → topic `transactions.dlq` (compteur Prometheus `fraud_dlq_total`).
- **Qualité des données** : Great Expectations (unicité, nullité, bornes, valeurs autorisées) ; la tâche échoue
  et le Gold n'est pas recalculé sur des données corrompues.
- **ML** : split **chronologique** (pas de fuite temporelle), métrique principale **AUC-PR**, `is_fraud` jamais
  utilisé comme feature, promotion du champion uniquement si l'AUC-PR s'améliore, explicabilité par contributions
  SHAP exactes (`/score?explain=true`).
- **Secrets** : jamais dans le dépôt (`.env` ignoré par git).

## Benchmarks (à mesurer toi-même)

Aucun chiffre n'est inventé ici. Une fois `make up` lancé, lis dans Grafana (« Fraud pipeline ») :
- **Débit** : `rate(fraud_tx_processed_total[1m])`
- **Latence de bout en bout** : `fraud_e2e_latency_seconds` (event_time → fin de traitement)

Augmente `EVENTS_PER_SEC` dans `.env` par paliers jusqu'à saturation, puis note tes valeurs et ta machine :

| EVENTS_PER_SEC | Débit mesuré | Latence moyenne | Machine |
|---|---|---|---|
| 200 | … | … | … |
| 2 000 | … | … | … |
| 10 000 | … | … | … |

`make bench` ne mesure que le **générateur** (plafond de la source), pas la plateforme.
Ligne de CV : remplace X et Y par **tes** valeurs mesurées.

## Tests

```bash
make test        # 40+ tests : génération, règles, ML, API, agent, qualité, équivalence Spark/pandas
make lint
```
La CI (GitHub Actions) exécute lint + tests (avec Spark local), valide `docker-compose` et construit les images.

## Optionnel : Trino + dbt

`docker compose --profile query up -d trino`, enregistrer les tables Gold
(`CALL delta.system.register_table(...)`), puis `cd dbt && dbt run`. Les identifiants MinIO de
`trino/catalog/delta.properties` doivent correspondre à ton `.env`.

## Kubernetes

Voir [`k8s/README.md`](k8s/README.md) : couche serving (Redis, API, agent, chatbot) sur k3s/minikube.

## Limites et améliorations futures

À lire honnêtement en entretien :

- **Données simulées** : le générateur injecte 3 types de fraude simples ; un modèle qui les détecte bien ne
  prouve pas la performance sur de la vraie fraude (qui évolue, est plus subtile, et dont les labels arrivent en retard).
- **Fuite légère dans le Gold** : les profils clients (`avg_amount_30d`) sont calculés sur tout Silver, y compris la
  période de test. Amélioration : profils *point-in-time* (calculés uniquement sur le passé de chaque transaction).
- **Streaming sans état Spark natif** : l'historique est relu depuis Silver (10 min) à chaque micro-batch. Simple et
  correct, mais moins scalable qu'un `applyInPandasWithState` ou un state store dédié (Flink).
- **Latence** : micro-batchs de 5 s → latence de l'ordre de quelques secondes, pas de la milliseconde.
- **CDC Debezium / Schema Registry Avro** : le schéma Avro est fourni (`ingestion/schema`) mais les messages sont en
  JSON validé côté Spark ; Debezium n'est pas branché (piste : PostgreSQL → Debezium → Kafka).
- **Kubernetes** : seule la couche serving est fournie ; Kafka/Spark/MinIO demandent des opérateurs Helm.
- **Airflow + `docker.sock`** : pratique en dev, à remplacer par `KubernetesPodOperator` en production.
- **Pas de détection de drift** (idée : Evidently) ni de test de charge (idée : Locust).

## Structure

```
common/      contrat de features + règles (Spark et pandas)
ingestion/   générateur + schéma Avro        streaming/  job Spark Structured Streaming
batch/       Silver→Gold, qualité, OPTIMIZE  ml/         entraînement, MLflow, explicabilité
airflow/     DAGs                            dbt/ trino/ couche SQL optionnelle
api/         scoring + alert-sink            agent/      agent d'investigation
chatbot/     interface Streamlit             monitoring/ Prometheus + Grafana
k8s/         manifestes                      tests/      pytest
```
