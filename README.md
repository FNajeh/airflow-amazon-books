# 📚 Airflow Amazon Books Pipeline

## Description
Pipeline ETL automatisé avec Apache Airflow pour extraire des données de livres 
sur Amazon et les stocker dans une base de données PostgreSQL.

## Architecture du Pipeline
fetch_book_data >> create_table >> insert_book_data

## Technologies utilisées
- **Apache Airflow 3** — Orchestration du pipeline
- **Python** — Logique métier et scraping
- **PostgreSQL** — Stockage des données
- **Docker** — Conteneurisation
- **BeautifulSoup** — Extraction des données web
- **pgAdmin** — Interface de gestion de la base de données

## Structure du projet
airflow-amazon-books/
├── dags/
│   └── amazon_dag.py
├── docker-compose.yaml
├── .gitignore
└── README.md

## Installation
# Cloner le projet
git clone https://github.com/FNajeh/airflow-amazon-books.git

# Lancer les conteneurs
docker compose up -d

# Accéder à Airflow
http://localhost:8080
