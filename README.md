# Pipeline Chicago Taxi Trips

Pipeline de données en local : on récupère les trajets de taxi de Chicago, on les nettoie avec Spark et on expose des agrégats pour la BI. Orchestré avec Airflow.

## Lancement

Prérequis : Docker avec 8 Go de RAM alloués, et les ports 5433, 8080, 8333, 8501 et 8888 libres.

```bash
cp .env.example .env    # mots de passe et clés, à personnaliser
docker compose up --build
```

Le DAG `taxi_pipeline` démarre tout seul et lance un run par mois (janvier, février, mars 2023). Compter environ 11 minutes pour les trois mois, plus le build des images la première fois.

- Airflow : http://localhost:8080 (pas de login)
- Dashboard : http://localhost:8501
- Fichiers du datalake : http://localhost:8888/buckets/datalake/
- Postgres : `localhost:5433`, base `analytics`, identifiants dans `.env`

Pour relancer un mois : dans Airflow, ouvrir le run et faire "Clear". Pour repartir de zéro : `docker compose down -v`.

Les 3 runs dans Airflow, un par mois :

![Airflow](docs/airflow.png)

Le dashboard :

![Dashboard](docs/dashboard.png)

## Architecture

```mermaid
flowchart LR
    API[API SODA] -->|ingest_bronze| B[(Bronze<br/>CSV)]
    B -->|bronze_to_silver<br/>Spark| S[(Silver<br/>Parquet)]
    S -->|silver_to_gold<br/>Spark| G[(Gold<br/>Parquet)]
    G -->|load_postgres| P[(Postgres)]
    P --> D[Dashboard Streamlit]
```

Bronze, silver et gold sont dans un stockage objet compatible S3 (SeaweedFS), avec un dossier par mois : `silver/taxi_trips/month=2023-01/`.

```
dags/       le DAG Airflow
jobs/       un script par étape
dashboard/  app Streamlit
sql/        création des tables Postgres
data/       noms des 77 zones de Chicago
tests/      tests unitaires et d'intégration
docs/       captures d'écran
```

Tables gold :

- `daily_kpis` : revenu, nombre de trajets et durée moyenne par jour
- `pickup_zones` : trajets et revenu par zone de prise en charge
- `hourly_demand` : trajets par jour et par heure
- `payment_types` : répartition par moyen de paiement

## Données

Source : [Taxi Trips 2013-2023](https://data.cityofchicago.org/Transportation/Taxi-Trips-2013-2023-/wrvz-psew). J'ai pris le 1er trimestre 2023, soit 1 446 439 trajets et environ 640 Mo de CSV.

Le téléchargement est la première tâche du DAG ([jobs/ingest_bronze.py](jobs/ingest_bronze.py)). On peut aussi le lancer à la main pour un mois :

```bash
docker compose exec airflow-scheduler python jobs/ingest_bronze.py 2023-01
```

Pour changer de période, modifier `start_date` et `end_date` dans [le DAG](dags/taxi_pipeline.py), puis relancer `docker compose up --build`.

L'API est lente et coupe les grosses requêtes, donc je télécharge jour par jour (6 en parallèle), avec pagination. À la fin, je compare le nombre de lignes avec celui annoncé par l'API et la tâche échoue s'il en manque.

En silver :

- je supprime les doublons et les lignes sans id, sans date ou avec un montant absent, négatif ou supérieur à 1000 $ ;
- environ 2 % des trajets ont une durée à 0 alors qu'ils ont été payés. Je les garde, sinon on perd du revenu, mais je mets la durée à null pour ne pas fausser les moyennes ;
- je normalise les noms de sociétés (`Taxicab Insurance Agency, LLC` et `Taxicab Insurance Agency Llc` sont la même).

Sur le trimestre, 1 347 lignes sont supprimées (0,1 %), presque toutes parce que le montant est vide. Il reste 1 445 092 trajets pour 36,8 M$. J'ai vérifié ces totaux avec une requête sur l'API : ils sont identiques pour chaque mois.

Le revenu correspond à `trip_total` : course, pourboire, péages et suppléments.

## Choix techniques

- **Un run par mois** : chaque tâche écrase le dossier du mois, donc on peut relancer sans créer de doublons.
- **Parquet** plutôt que Delta ou Iceberg : on réécrit toujours un mois entier, je n'avais pas besoin de merge. En contrepartie, l'écrasement n'est pas atomique : si un job plante en pleine écriture, il faut le relancer.
- **Spark en local** dans le conteneur Airflow : suffisant pour ce volume, et plus simple qu'un cluster. Du coup, un seul run à la fois.
- **SeaweedFS** : je voulais du S3 en local et MinIO n'est plus publié sur Docker Hub.
- **Postgres** devant le dashboard : les agrégats sont petits, et n'importe quel outil BI sait s'y connecter.

## Tests

```bash
# unitaires : ingestion (API simulée), nettoyage, agrégats, DAG
docker compose run --rm --no-deps airflow-scheduler bash -c "pytest tests/unit"

# intégration : les 4 jobs à la suite, avec le vrai stockage S3 et le vrai Postgres
docker compose run --rm airflow-scheduler bash -c "pytest tests/integration"
```

Le test d'intégration utilise un échantillon de vrais trajets, dans un bucket et un schéma Postgres à part. Il vérifie que les totaux retombent sur ceux du fichier source, et que relancer un mois ne change rien.

Le lint (`ruff`) et les tests tournent aussi dans la CI GitHub Actions.

## Avec plus de temps

- garder les lignes supprimées dans une table à part, avec la raison
- des alertes quand un run échoue
- un vrai cluster Spark, et un gestionnaire de secrets (Vault, AWS Secrets Manager) à la place du `.env`
- ajouter les données 2024 et suivantes, qui sont dans un autre dataset
