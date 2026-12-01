"""Projet pédagogique : architecture Lambda (flux + batch) de bout en bout.

Organisation du paquet, qui suit les couches de l'architecture :

    ingestion/       -> alimentation de Kafka (producteur Avro)
    speed_layer/     -> Spark Structured Streaming (vues temps réel)
    batch_layer/     -> Spark batch sur le master dataset (vues exactes)
    serving_layer/   -> fusion batch + speed et comparaison
    dashboard/       -> application Streamlit
    common/          -> briques partagées par toutes les couches
"""

__version__ = "1.0.0"
