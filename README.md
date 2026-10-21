🇫🇷 Français | readme in english 👉 [🇬🇧 English](README.en.md)

# Pipeline temps réel de tickets clients avec Redpanda & PySpark

POC réalisé pour InduTech dans le cadre d'un projet de gestion de tickets clients en temps réel. L'idée de départ : simuler un flux continu de demandes clients (support, facturation, réclamations...), le faire transiter par Redpanda, puis le traiter avec PySpark pour en tirer des statistiques exploitables, le tout packagé dans des conteneurs Docker pour que ça tourne n'importe où sans installation manuelle.

## Contexte

InduTech reçoit des tickets clients en continu et veut un système capable de :
- ingérer ces tickets en temps réel dès leur création,
- les enrichir automatiquement (attribution d'une équipe de support selon le type de demande),
- en sortir des indicateurs (nombre de tickets par type),
- et sauvegarder tout ça dans des fichiers exploitables pour une analyse ultérieure.

Ce dépôt contient un POC fonctionnel qui répond à ce besoin, entièrement conteneurisé.

## Architecture

```mermaid
flowchart LR
    subgraph Docker["🐳 Docker Compose"]
        direction LR
        INIT[redpanda-topic-init]
        RP[(Redpanda<br/>topic: client_tickets)]
        PROD[Producer<br/>producer.py]
        CONS[Consumer PySpark<br/>consumer_spark.py]
        CONSOLE[Redpanda Console<br/>localhost:8080]

        INIT -. crée le topic .-> RP
        PROD -->|tickets JSON| RP
        RP -->|lecture en streaming| CONS
        RP -. monitoring .-> CONSOLE
    end

    CONS --> PARQUET[["export_tickets_parquet/"]]
    CONS --> JSON[["export_insights_json/"]]
    CONS --> LIVE[["affichage console live"]]
```

Le producer génère un ticket toutes les quelques secondes et l'envoie à Redpanda. Le consumer PySpark lit ce flux en continu, ajoute une colonne "équipe de support" selon le type de demande, calcule le nombre de tickets par catégorie, et exporte le tout en Parquet et en JSON. Redpanda Console permet d'inspecter le topic en direct depuis un navigateur.

## Stack technique

- **Redpanda** — plateforme de streaming compatible Kafka, plus légère qu'un cluster Kafka classique
- **PySpark 3.5.1** (Structured Streaming) — traitement du flux en temps réel
- **Python 3** — génération des tickets (`kafka-python`)
- **Docker & Docker Compose** — orchestration de l'ensemble
- **Redpanda Console** — interface web de monitoring

## Structure du projet

```
.
├── producer.py                  # génère et envoie les tickets vers Redpanda
├── consumer_spark.py             # lit, transforme et exporte les tickets
├── Dockerfile.redpanda           # image du serveur Redpanda
├── Dockerfile.producer           # image du générateur de tickets
├── Dockerfile.consumer           # image du traitement PySpark
├── docker-compose.yml            # orchestration des 5 conteneurs
├── requirements-producer.txt
├── requirements-consumer.txt
├── .dockerignore
└── README.md
```

## Installation et lancement

Prérequis : Docker Desktop installé et lancé.

```bash
git clone <url-de-ce-depot>
cd <nom-du-dossier>
docker compose up --build
```

Cette commande construit les images et démarre les 5 conteneurs dans le bon ordre : Redpanda démarre en premier, le topic `client_tickets` est créé automatiquement, puis le producer et le consumer se lancent.

Pour arrêter proprement :

```bash
docker compose down
```

Une fois lancé :
- Les logs du producer et du consumer s'affichent directement dans le terminal.
- L'interface Redpanda Console est accessible sur [http://localhost:8080](http://localhost:8080), avec un aperçu en direct du topic et des messages qui y transitent.
- Les résultats du traitement apparaissent dans deux dossiers créés automatiquement à la racine du projet : `export_tickets_parquet/` et `export_insights_json/`.

## Démonstration vidéo


[Voir la démonstration du pipeline](https://youtu.be/Lvz9GBYO-IA)

## Résultats générés

- `export_tickets_parquet/` — chaque ticket traité, enrichi avec son équipe de support assignée, au format Parquet
- `export_insights_json/` — le nombre de tickets par type de demande, exporté en JSON à chaque nouveau lot traité
- `checkpoints/` — dossiers techniques utilisés par Spark pour reprendre le traitement là où il s'était arrêté en cas de redémarrage

## Points traités pour la robustesse du pipeline

- **Mémoire** : la session Spark est configurée avec une allocation mémoire dédiée pour le driver et l'executor plutôt que de laisser les valeurs par défaut.
- **Résilience** : les erreurs (par exemple une coupure de connexion à Redpanda) sont interceptées pour éviter un arrêt brutal du pipeline, et chaque flux dispose de son propre point de reprise (checkpoint).
- **Portabilité** : l'adresse de Redpanda n'est jamais écrite en dur dans le code — elle est lue depuis une variable d'environnement, ce qui permet au même code de fonctionner aussi bien en local qu'en conteneur.

## --- 👤 Auteur---
YILMAZ - AD 
Projet réalisé dans le cadre de la formation **Data Engineer** — OpenClassrooms  
