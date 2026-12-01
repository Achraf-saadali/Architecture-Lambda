.DEFAULT_GOAL := help
.PHONY: help install test up up-lite down clean logs producer producer-stop download-data hive-ddl demo-ui

help:  ## Liste des commandes
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-16s %s\n", $$1, $$2}'

install:  ## Installe le paquet et les dépendances de développement
	pip install -e ".[dev,ingest,spark,ui]"

test:  ## Lance les tests (Spark local requis pour les tests Spark)
	pytest -q

up:  ## Démarre toute la stack (Kafka, Spark, Hive, Airflow, Zeppelin, Streamlit)
	docker compose --profile warehouse up -d --build

up-lite:  ## Démarre sans Hive ni Zeppelin (machine modeste)
	docker compose up -d --build

down:  ## Arrête la stack (les données sont conservées)
	docker compose --profile warehouse --profile producer down

clean:  ## Arrête la stack ET supprime les données
	docker compose --profile warehouse --profile producer down -v

logs:  ## Journaux de la speed layer
	docker compose logs -f speed-layer

producer:  ## Lance le flux d'événements (données synthétiques ou réelles si téléchargées)
	docker compose --profile producer up -d producer

producer-stop:  ## Arrête le flux d'événements
	docker compose --profile producer stop producer

download-data:  ## Télécharge NYC TLC (janvier 2024) et UCI Online Retail dans le volume
	docker compose run --rm data-init python -m lambda_arch.ingestion.download --taxi-month 2024-01 --retail

hive-ddl:  ## Rejoue le DDL Hive (utile après un redémarrage du metastore)
	docker compose --profile warehouse run --rm hive-init

demo-ui:  ## Tableau de bord seul, sur des vues de démonstration (sans infrastructure)
	python scripts/make_demo_views.py && streamlit run src/lambda_arch/dashboard/app.py
