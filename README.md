# Architecture Lambda : traitement et visualisation de données en flux et en batch

Projet de bout en bout qui met en œuvre l'architecture Lambda avec **Apache Kafka**, **Spark (Structured Streaming)**, **Apache Hive** (Avro et Parquet), **Apache Airflow**, **Apache Zeppelin** et un tableau de bord **Streamlit**. Les jeux de données sont **NYC TLC Trip Record Data** et **UCI Online Retail**, rejoués comme un flux d'événements.

---

## 1. Le principe en quelques lignes

Une architecture Lambda répond à une contradiction : on veut des résultats **immédiats** et des résultats **exacts**. Aucun traitement ne fait les deux bien. On combine donc deux chemins alimentés par le même flux :

| Couche | Objectif | Technologie ici | Latence | Exactitude |
|---|---|---|---|---|
| Speed layer | Voir l'activité tout de suite | Spark Structured Streaming | secondes | approximative (événements tardifs ignorés) |
| Batch layer | Chiffres de référence | Spark batch, Hive, Airflow | minutes | exacte (recalcul complet) |
| Serving layer | Présenter une vue unique | Hive, Zeppelin, Streamlit | n/a | batch avant le *cutoff*, speed après |

```mermaid
flowchart LR
    S["Sources<br/>NYC TLC, UCI Retail"] --> P["Producteur Python<br/>(Avro)"]
    P --> K[("Kafka<br/>taxi_trips, retail_events")]

    K --> SP["Spark Structured Streaming<br/>agrégats par fenêtre"]
    SP --> SV[("Journal temps réel<br/>Parquet")]

    K --> AR["Spark Structured Streaming<br/>archivage"]
    AR --> MD[("Master dataset<br/>Avro, table Hive")]
    MD --> BJ["Spark batch<br/>orchestré par Airflow"]
    BJ --> BV[("Vues batch<br/>Parquet, tables Hive")]

    SV --> SERV{{"Serving layer<br/>fusion + comparaison"}}
    BV --> SERV
    SERV --> Z["Zeppelin<br/>(SQL sur Hive)"]
    SERV --> ST["Streamlit<br/>(Parquet)"]
```

## 2. Correspondance avec le cahier des charges

| Exigence | Réalisation | Fichiers |
|---|---|---|
| Kafka pour l'ingestion en streaming | Broker KRaft, deux topics, producteur Python sérialisant en Avro | `docker-compose.yml`, `ingestion/producer.py` |
| Speed layer : Spark Streaming, vues temporaires ou actualisées | Agrégats par fenêtre d'une minute, mode *update*, journal Parquet de mises à jour | `speed_layer/streaming_job.py` |
| Batch layer : données de référence dans Hive | Master dataset Avro, tables Hive externes | `batch_layer/batch_job.py`, `hive/hive_ddl.sql` |
| Avro pour l'échange et la sérialisation | Messages Kafka et master dataset en Avro, un seul contrat `.avsc` | `src/lambda_arch/schemas/` |
| Parquet pour les vues analytiques | Vues minute, vues horaires, curseur de fusion | `batch_layer/batch_job.py` |
| Automatisation avec Airflow | DAG toutes les 10 minutes : attente, Spark, validation, cohérence | `airflow/dags/lambda_batch_dag.py` |
| Serving : résultats et tableaux de bord Zeppelin | Notebook SQL sur les tables et vues Hive | `zeppelin/notebook/` |
| Comparer batch et streaming | Vue Hive `*_comparison`, métriques, historique, onglet dédié | `serving_layer/merge.py`, `serving_layer/consistency.py` |
| Datasets NYC TLC et UCI Online Retail | Lecture obligatoire des fichiers réels téléchargés | `ingestion/sources.py`, `ingestion/download.py` |

## 3. Choix de conception à connaître

**Une seule logique d'agrégation.** Le piège classique d'une Lambda est d'écrire le calcul deux fois (une fois pour le flux, une fois pour le batch) et d'obtenir des résultats qui divergent. Ici, `common/aggregation.py` contient l'unique fonction `windowed_aggregate`, appelée par la speed layer sur un DataFrame en streaming et par la batch layer sur un DataFrame statique. Les dimensions et mesures sont déclarées une seule fois dans `datasets.py`. Tout écart observé entre les deux couches vient donc des **données** (événements tardifs), jamais d'un bug de duplication.

**Structured Streaming plutôt que DStream.** L'énoncé parle de « Spark Streaming ». L'ancienne API DStream est dépréciée ; on utilise son successeur, Structured Streaming, qui offre l'API DataFrame commune au batch.

**Temps événement et événements tardifs.** Le producteur lit les fichiers réels historiques ; `event_time` est l'instant d'émission dans Kafka et `source_time` la date d'origine. Par défaut, 3 % des événements reçoivent un retard simulé de 90 à 180 s. Le *watermark* de la speed layer (1 minute) les ignore ; le master dataset, lui, les conserve. C'est la démonstration concrète de la différence entre les couches, visible dans l'onglet « Serving layer ».

**Reprise persistante.** La position du producteur est enregistrée dans `/data/checkpoints/producer/<dataset>.json`. Le volume Kafka est également persistant. Un arrêt ou un redémarrage reprend donc au prochain rang du fichier source ; il ne recommence pas au rang zéro. Le curseur est réinitialisé seulement si le fichier source est remplacé.

**Journal de mises à jour plutôt que table mutable.** À chaque micro-lot, la speed layer ajoute (append) les fenêtres modifiées dans un journal Parquet. Le serving layer garde pour chaque clé la version la plus récente (`ROW_NUMBER` en Hive, `drop_duplicates` en pandas). Pas de verrou, pas de lecture incohérente, historique conservé.

**Le cutoff, frontière de fusion.** Le batch ne publie que les minutes complètes, jusqu'à un `cutoff` (début de la minute du dernier événement archivé). Il est écrit **en dernier** dans `views/batch/watermark/`. Le serving layer prend le batch avant le cutoff, la speed layer à partir du cutoff.

**Recalcul complet, vues jetables.** Le master dataset est immuable et fait foi. Chaque exécution batch relit tout, dédoublonne sur `event_id` (Kafka garantit « au moins une fois »), recalcule, vérifie que la somme des fenêtres égale le nombre d'événements bruts, puis publie par remplacement de dossier (aucun lecteur ne voit une vue à moitié écrite).

**Spark lit des chemins, Hive décrit les fichiers.** Les tables Hive sont externes et pointent vers les dossiers où Spark écrit. Spark n'interroge pas le metastore, ce qui évite les incompatibilités de versions entre Spark 3.5 et Hive 4. Le DDL est exécuté par Hive lui-même (beeline).

**Limites assumées** : pas de Schema Registry (le contrat `.avsc` est partagé par fichier), Spark en mode local dans les conteneurs (passer `SPARK_MASTER` vers un cluster ne demande aucun changement de code), partitionnement horaire du master dataset non implémenté, journal speed non compacté.

## 4. Structure du dépôt

```
Architecture-Lambda/
├── docker-compose.yml          Stack complète (profils : warehouse, producer)
├── Makefile                    Commandes courantes (make help)
├── pyproject.toml              Paquet Python et dépendances par couche
├── docker/                     Images : pipeline (Spark + Java), UI, Airflow
├── hive/hive_ddl.sql           Bases, tables externes Avro/Parquet, vues de serving
├── airflow/dags/               DAG lambda_batch_layer
├── zeppelin/notebook/          Notebook SQL du serving layer
├── scripts/make_demo_views.py  Vues de démonstration pour tester l'interface seule
├── tests/                      Tests unitaires et tests Spark locaux
└── src/lambda_arch/
    ├── config.py               Paramètres et chemins du data lake
    ├── datasets.py             Registre : dimensions et mesures (source unique)
    ├── schemas/                Contrats Avro (Kafka, master dataset, Hive)
    ├── common/                 SparkSession, agrégation partagée, utilitaires
    ├── ingestion/              Sources, événements Avro, producteur Kafka, téléchargement
    ├── speed_layer/            Job Structured Streaming (agrégats + archivage)
    ├── batch_layer/            Job batch Spark, validations
    ├── serving_layer/          Lecture, fusion, comparaison, cohérence
    └── dashboard/              Application Streamlit
```

## 5. Prérequis

- Docker et Docker Compose v2 (8 Go de RAM conseillés pour la stack complète ; `make up-lite` demande moins).
- Accès Internet au premier lancement (images, connecteurs Spark depuis Maven Central).
- Python 3.10 ou plus uniquement pour les tests et pour `make demo-ui`.

## 6. Démarrage rapide

```bash
git clone https://github.com/Achraf-saadali/Architecture-Lambda.git
cd Architecture-Lambda

make download-data  # une fois : télécharge les sources réelles dans le volume
make up             # Kafka, Spark, Hive, Airflow, Zeppelin, Streamlit
make producer       # démarre ou reprend le flux réel
```

Attendre 2 à 3 minutes (premier téléchargement des connecteurs Spark, puis première exécution du DAG). Ensuite :

| Service | Adresse | Remarque |
|---|---|---|
| Tableau de bord Streamlit | http://localhost:8501 | actualisation automatique |
| Airflow | http://localhost:8080 | identifiants : `docker compose exec airflow cat /opt/airflow/standalone_admin_password.txt` (utilisateur `admin`) |
| Zeppelin | http://localhost:8082 | voir section 8 |
| HiveServer2 | `jdbc:hive2://localhost:10000` | interface web : http://localhost:10002 |
| Kafka (depuis l'hôte) | `localhost:29092` | |

Dans Airflow, activer le DAG `lambda_batch_layer` (il s'exécute ensuite toutes les 10 minutes ; on peut le déclencher manuellement).

### Données réelles

```bash
make download-data   # NYC TLC (janvier 2024) et UCI Online Retail, dans le volume Docker
make producer-stop && make producer
```

Le producteur refuse de démarrer si un fichier réel manque. Options utiles :
`--rate` (événements/s), `--late-ratio` (part d'événements tardifs), `--loop`, `--limit`.

### Arrêt

```bash
make down    # conserve les données
make clean   # supprime aussi les données
```

## 7. Lire les couches

**Speed layer.** `docker compose logs -f speed-layer`. Les fichiers apparaissent dans `/data/views/speed/<dataset>_minute/` (un petit fichier Parquet par micro-lot) et `/data/lake/raw/<dataset>_events/` (Avro, toutes les 30 s).

**Batch layer.** Dans Airflow, chaque exécution enchaîne `wait_master_dataset` → `spark_batch` → `validate_views` → `measure_consistency`, pour chaque jeu de données. Les vues sont publiées dans `/data/views/batch/`.

**Requêtes SQL directes.**

```bash
docker compose exec hiveserver2 beeline -u jdbc:hive2://localhost:10000 \
  -e "SELECT source, COUNT(*) FROM lambda_serving.taxi_merged GROUP BY source"
```

## 8. Zeppelin

Le notebook `Lambda - serving layer` est monté automatiquement. Il faut une seule fois configurer l'interpréteur JDBC (menu *Interpreter*, `jdbc`) :

| Propriété | Valeur |
|---|---|
| `default.driver` | `org.apache.hive.jdbc.HiveDriver` |
| `default.url` | `jdbc:hive2://hiveserver2:10000` |
| `default.user` | `hive` |
| Dépendance | `org.apache.hive:hive-jdbc:3.1.3` et `org.apache.hadoop:hadoop-common:3.3.6` |

Les paragraphes utilisent `%jdbc(hive)` : créer un préfixe `hive` en dupliquant ces propriétés sous `hive.driver`, `hive.url` et `hive.user`, ou remplacer `%jdbc(hive)` par `%jdbc`. Si une version de pilote pose problème avec Hive 4, essayer une autre version de `hive-jdbc`.

## 9. Tableau de bord Streamlit

Application volontairement sobre : un onglet par couche, bleu pour la speed layer, vert pour la batch layer. Le schéma de l'onglet « Architecture » est animé (le sens de circulation des données), les indicateurs glissent vers leurs nouvelles valeurs à chaque actualisation, et un point pulsant indique la fraîcheur des données. Les animations respectent le réglage système « réduire les animations ».

L'application lit directement les fichiers Parquet : elle n'a besoin ni de Spark, ni de Kafka, ni de Hive.

Pour travailler sur l'interface seule, sans infrastructure :

```bash
pip install -e ".[ui]"
make demo-ui     # génère des vues de démonstration, puis lance Streamlit
```

Ces vues sont simulées (voir `scripts/make_demo_views.py`) et ne remplacent pas le pipeline.

## 10. Tests

```bash
pip install -e ".[dev,ingest,spark,ui]"
pytest -q
```

Les tests couvrent la cohérence du registre et des contrats Avro, l'aller-retour d'un événement en Avro, la logique de fusion et de comparaison, et, avec un vrai Spark local, l'agrégation (comparée à pandas), le cutoff, la réconciliation et l'idempotence du batch. Le transport Kafka, le format Avro côté Spark et les services Hive, Airflow et Zeppelin sont validés par la stack Docker.

## 11. Dépannage

| Symptôme | Piste |
|---|---|
| Streamlit affiche « Aucune donnée temps réel » | Le producteur n'est pas lancé (`make producer`), ou la speed layer télécharge encore ses connecteurs (`make logs`). |
| « Aucun recalcul batch publié » | Activer le DAG dans Airflow ; il faut au moins un fichier Avro dans le master dataset (30 s à 1 min après le début du flux). |
| Les tables Hive n'existent plus | Le metastore est embarqué et non persistant : `make hive-ddl`. |
| Erreur de permission sur `/data` | Relancer `docker compose up data-init` ; le service ouvre les droits du volume. |
| Écart speed / batch important | Normal avec des événements tardifs ; réduire `--late-ratio` ou augmenter `WATERMARK` (variable d'environnement de la speed layer). |

## 12. Pistes d'amélioration

Schema Registry et évolution de schéma, partitionnement horaire du master dataset avec ajout de partitions Hive, compaction du journal speed après absorption par le batch, cluster Spark et HDFS, exécuteur Airflow distribué, supervision des lags Kafka.

## Références

NYC TLC Trip Record Data : https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page. UCI Online Retail : https://archive.ics.uci.edu/dataset/352/online+retail. N. Marz et J. Warren, *Big Data: Principles and best practices of scalable realtime data systems*, Manning, 2015.
