# Lambda Observatory

Projet de bout en bout mettant en œuvre une architecture Lambda avec Kafka, Spark Structured Streaming, Spark batch, Airflow, Hive, Zeppelin et Streamlit. Le flux unique rejoue le fichier réel **UCI Online Retail** : `source_time` conserve la date d'origine et `event_time` l'instant d'émission dans Kafka.

## Architecture

```mermaid
flowchart LR
  S[UCI Online Retail] --> P[Producteur Python Avro]
  P --> K[(Kafka retail_events)]
  K --> SP[Speed layer Spark]
  K --> AR[Archivage Avro]
  AR --> B[Batch Spark orchestré par Airflow]
  SP --> SV[Serving cutoff]
  B --> SV
  SV --> UI[Streamlit / Zeppelin / Hive]
```

Kafka alimente deux chemins : la speed layer agrège les fenêtres d'une minute avec un trigger fixe de 3 secondes, tandis que l'archivage conserve chaque événement Avro. Airflow recalcule les vues batch depuis le master dataset ; la serving layer utilise le batch jusqu'au cutoff puis la speed layer pour les fenêtres suivantes.

## Démarrage

```bash
make install
make up
make producer
```

`make up` arrête la stack, vide les volumes de données sous `/data` en conservant `/data/source`, puis reconstruit et démarre les services. Le producteur télécharge automatiquement `online_retail.csv` si le fichier est absent et journalise sa taille avec le préfixe `DONNÉES RÉELLES`.

Services : Streamlit sur `8501`, Airflow sur `8080`, Zeppelin sur `8082`, HiveServer2 sur `10000`. Le seul topic applicatif est `retail_events`.

## Vérification

```bash
make test
make clean && make up
make producer
```

Le DAG `lambda_batch_layer` attend le master dataset, lance `spark_batch`, valide les vues, puis mesure la cohérence. Les chemins partagés sont `/data/lake/raw/retail_events`, `/data/views/batch/retail_minute`, `/data/views/batch/retail_hourly`, `/data/views/speed/retail_minute` et `/data/views/serving/consistency`.
