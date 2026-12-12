.DEFAULT_GOAL := help
.PHONY: help install test up up-lite down clean logs producer producer-stop download-data hive-ddl

help: ## Liste des commandes
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-16s %s\n", $$1, $$2}'
install: ## Installe le paquet et les dépendances de développement
	pip install -e ".[dev,ingest,spark,ui]"
test: ## Lance les tests (Spark local requis pour les tests Spark)
	PYTHONPATH=src pytest -q
up: ## Réinitialise /data sauf source puis démarre toute la stack
	$(MAKE) down
	docker compose run --rm --build --entrypoint sh data-init -c 'find /data -mindepth 1 -maxdepth 1 ! -name source -exec rm -rf {} +'
	docker compose --profile warehouse up -d --build
up-lite: ## Réinitialise /data sauf source puis démarre la stack légère
	$(MAKE) down
	docker compose run --rm --build --entrypoint sh data-init -c 'find /data -mindepth 1 -maxdepth 1 ! -name source -exec rm -rf {} +'
	docker compose up -d --build
down: ## Arrête la stack
	docker compose --profile warehouse --profile producer down
clean: ## Arrête la stack et supprime ses volumes
	docker compose --profile warehouse --profile producer down -v
logs: ## Affiche les journaux de la speed layer
	docker compose logs -f speed-layer
producer: ## Lance le rejeu réel Online Retail
	docker compose --profile producer up -d producer
producer-stop: ## Arrête le rejeu Online Retail
	docker compose --profile producer stop producer
download-data: ## Télécharge Online Retail dans le volume source
	docker compose run --rm data-init python -m lambda_arch.ingestion.download
hive-ddl: ## Rejoue le DDL Hive
	docker compose --profile warehouse run --rm hive-init
