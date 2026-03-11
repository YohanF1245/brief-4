## Description du projet

Ce projet met en place une petite plateforme de data engineering autour des données de criminalité de la ville de Chicago, en se basant sur :
- **Airflow** (gestion des workflows et orchestrateur)
- **PostgreSQL** (base opérationnelle Airflow) et **`data-db`** (base métier pour les données de crimes)
- **Soda** (contrôles de qualité de données)
- Des **DAGs Airflow** et scripts Python pour charger, transformer et contrôler les données.

L’objectif est de :
- **récupérer les données brutes** via une API publique,
- **les charger dans la base `data-db`**,
- **effectuer des contrôles de qualité** (Soda) sur les données,
- **tracer les résultats des checks dans une table dédiée** et dans les **logs Airflow**.

---

## Architecture technique

- **Conteneurisation** : `docker-compose.yaml`
  - Service `postgres` : base Airflow (métadonnées).
  - Service `data-db` : base PostgreSQL métier pour les données de Chicago.
    - Port hôte : `6543`
    - Connexion interne Docker : `postgresql://data:data@data-db:5432/data`
  - Service `redis` : broker Celery pour les workers Airflow.
  - Services Airflow : `airflow-scheduler`, `airflow-worker`, `airflow-triggerer`, `airflow-apiserver`, etc.
  - Montage des dossiers :
    - `./dags` → `/opt/airflow/dags`
    - `./logs` → `/opt/airflow/logs`
    - `./config` → `/opt/airflow/config`
    - `./plugins` → `/opt/airflow/plugins`

- **Variables d’environnement** : `.env`
  - `AIRFLOW_UID`, `AIRFLOW_PROJ_DIR` : configuration standard Airflow Docker.
  - `_PIP_ADDITIONAL_REQUIREMENTS` : installation automatique des dépendances Python dans les conteneurs Airflow :
    - `soda-core`, `soda-core-postgres` (qualité de données)
    - `requests` (appel API Chicago)

- **Connexion Airflow vers `data-db`**
  - Variable d’environnement dans `docker-compose.yaml` :
    - `AIRFLOW_CONN_DATA_DB='postgresql://data:data@data-db:5432/data'`
  - Cela crée une **connexion Airflow** nommée `DATA_DB` (ou `data_db` selon l’ID utilisé dans le code) utilisable dans les DAGs (via `PostgresHook` ou Soda).

---

## Processus de bout en bout

### 1. Récupération et chargement des données brutes (API Chicago → `data-db`)

- **API utilisée**
  - URL principale de la pipeline :
    - `https://data.cityofchicago.org/resource/ijzp-q8t2.json?$limit=20000`
  - Jeu de données : **Crimes - 2001 to Present** (identifiant `ijzp-q8t2`).

- **DAG Airflow de chargement (bronze / raw)** : `dags/b_raw_crimes.py`
  - Responsable de **récupérer les données brutes** depuis l’API Chicago et de les déposer dans la base `data-db` (table raw).
  - Étapes typiques (logique conceptuelle) :
    1. Appel HTTP à l’API `ijzp-q8t2`.
    2. Conversion JSON → DataFrame.
    3. Insertion / écriture des données dans une table PostgreSQL (schéma bronze / raw).
  - Les logs de ce DAG sont visibles dans le dossier monté `logs/` et dans l’interface Airflow (onglet *Log* de la tâche).

- **DAG Airflow de chargement complet dans `data-db`** : `dags/chicago_crimes_to_data_db.py`
  - DAG dédié à l’**enfournement complet** des données dans `data-db`.
  - Paramètres principaux :
    - URL : `https://data.cityofchicago.org/resource/ijzp-q8t2.json?$limit=20000`
    - Connexion Postgres : `data_db` / `DATA_DB` (vers `data-db`).
    - Table cible : `public.chicago_crimes`.
  - Processus :
    1. Appel API avec `requests` (timeout configuré).
    2. Conversion des données JSON en `pandas.DataFrame`.
    3. **Flatten / sérialisation des colonnes de type dictionnaire** (ex. `location`) en JSON texte pour compatibilité PostgreSQL.
    4. Écriture dans la table `chicago_crimes` (mode `replace` à chaque exécution).
  - Logs :
    - Disponibles dans l’UI Airflow (tâche unique) et dans les fichiers `logs/` correspondants.

---

## Transformations (silver layer)

- **DAG de transformation silver** : `dags/s_silver_crimes.py`
  - Prend les données brutes (bronze / raw) provenant de `b_raw_crimes` ou de `chicago_crimes_to_data_db`.
  - Applique des **transformations métier** pour constituer une table **silver** :
    - normalisation de types,
    - filtres de dates / années,
    - nettoyage de valeurs aberrantes,
    - renommage de colonnes plus lisibles, etc.
  - Produit une table PostgreSQL structurée (par ex. `silver_chicago_crimes`).
  - Les transformations sont exécutées dans Airflow, et chaque étape laisse des **traces dans les logs Airflow**.

---

## Contrôles de qualité (Soda)

### 1. Checks Soda sur la base `data-db` (DAG `s_silver_check.py`)

- **Fichier de configuration Soda** : `soda_check.yaml` / `s_crime_check.yml` + éventuelle config `soda_config.yml` dans `/opt/airflow/dags`.
  - Décrit :
    - la **data source** `data_db` (connexion à `data-db`),
    - les **checks** à exécuter sur des tables (par ex. `chicago_crimes`, `chicago_crimes_silver`).
  - Checks actuellement définis dans `s_crime_check.yml` pour `chicago_crimes_silver` :
    - **Volume / complétude globale** :
      - `row_count > 0`
      - `missing_count(id) = 0`
      - `duplicate_count(id) = 0`
    - **Dates et fraîcheur de mise à jour** :
      - `missing_percent(crime_date) = 0`
      - `missing_percent(updated_on) < 1`
    - **Géolocalisation** :
      - `missing_percent(latitude) < 1`
      - `missing_percent(longitude) < 1`
      - `min(latitude) >= -90` et `max(latitude) <= 90`
      - `min(longitude) >= -180` et `max(longitude) <= 180`
    - **Informations descriptives** :
      - `missing_percent(primary_type) < 1`
      - `missing_percent(description) < 1`
    - **Champs booléens métier** :
      - `missing_percent(arrest) < 1`
      - `missing_percent(domestic) < 1`
    - **Localisation administrative** :
      - `missing_percent(x_coordinate) < 5`
      - `missing_percent(y_coordinate) < 5`
      - `missing_percent(beat) < 5`
      - `missing_percent(district) < 5`
      - `missing_percent(ward) < 5`
      - `missing_percent(community_area) < 5`
    - **Adresse textuelle** :
      - `missing_percent(address) < 50`
      - `missing_percent(city) < 50`
      - `missing_percent(state) < 50`
      - `missing_percent(zip) < 50`

- **Propositions de checks complémentaires (à ajouter dans `s_crime_check.yml` selon besoin)** :
  - **Stabilité du volume** (anomalies de charge) :
    - `change_over_time(row_count) between -0.2 and 0.2` (pour surveiller une variation trop forte du nombre de lignes d’un run à l’autre).
  - **Contrainte métier sur l’année** :
    - `min(year) >= 2001`
    - `max(year) <= current_year()`
  - **Distribution des types de crimes** :
    - `invalid_percent(primary_type) < 5` avec une liste blanche (`valid_values`) si tu figes un référentiel.
  - **Coherence géo / admin** :
    - checks de corrélation simple (ex. `missing_percent(ward) < 10` ET `missing_percent(community_area) < 10`), ou usage de `failed rows` si tu veux détailler les lignes invalides.
  - **Contrainte de fraîcheur globale de la table** :
    - `freshness(updated_on) < 2d` (ou une durée adaptée) si tu ajoutes une colonne de dernière mise à jour de pipeline.

- **DAG Soda de contrôle qualité** : `dags/s_silver_check.py`
  - Utilise `soda.scan.Scan` pour exécuter les checks Soda sur la data source `data_db`.
  - Étapes principales :
    1. Initialisation d’un `Scan`.
    2. `scan.set_data_source_name("data_db")` pour pointer sur la base `data-db`.
    3. Ajout de la configuration et des fichiers de checks :
       - `scan.add_configuration_yaml_file("/opt/airflow/dags/soda_config.yml")`
       - `scan.add_sodacl_yaml_file("/opt/airflow/dags/s_crime_check.yml")`
    4. `scan.execute()` pour lancer les checks.
    5. Récupération des résultats :
       - `results = scan.get_scan_results()`

- **Persistance des résultats de qualité dans `data-db`**
  - Le même DAG `s_silver_check.py` :
    - Récupère les résultats de `results["checks"]`.
    - Utilise un `PostgresHook(postgres_conn_id="DATA_DB")`.
    - Crée une table dédiée (si nécessaire) :
      - `soda_results(id SERIAL PRIMARY KEY, check_name TEXT, outcome TEXT, executed_at TIMESTAMP DEFAULT NOW())`
    - Pour chaque check, insère une ligne avec :
      - `check_name` : nom du check Soda,
      - `outcome` : résultat (`pass`, `fail`, `warn`, …),
      - `executed_at` : timestamp d’exécution.

- **Logs des checks Soda**
  - Les exécutions Soda via le DAG sont loggées dans :
    - Les logs de tâche Airflow (`s_silver_check` → tâche `run_soda_scan`),
    - Le dossier monté `logs/` (sous-répertoires correspondant au DAG et à la tâche).

---

## Logs et observabilité

- **Logs Airflow**
  - Montés sur le dossier local `./logs`.
  - Pour chaque DAG (`b_raw_crimes`, `chicago_crimes_to_data_db`, `s_silver_crimes`, `s_silver_check`, etc.), Airflow conserve :
    - Les logs de **scheduling** (dag processor),
    - Les logs d’**exécution de tâche** (succès / erreurs, détails des requêtes SQL, nombre de lignes traitées, messages Soda, etc.).

- **Logs Soda**
  - Inclusions dans les logs Airflow (tâches utilisant `Scan`).
  - Résumés des checks (succès / échecs) dans la table `soda_results` de `data-db`.

---

## Lancement et utilisation

### 1. Démarrer l’infrastructure

```bash
docker compose up -d
```

- Airflow UI : `http://localhost:8081`
- Flower : `http://localhost:5556`
- Base `data-db` depuis l’hôte :
  - Host : `localhost`
  - Port : `6543`
  - Utilisateur : `data`
  - Mot de passe : `data`
  - Base : `data`

### 2. Exécuter les DAGs principaux

Dans l’UI Airflow :

- **Chargement des données Chicago dans `data-db`**
  - DAG : `chicago_crimes_to_data_db`
  - Action : *Trigger DAG* → attend la fin du run.

- **Transformation silver**
  - DAG : `s_silver_crimes`
  - Produit une table silver nettoyée / enrichie dans `data-db`.

- **Checks de qualité Soda**
  - DAG : `s_soda_check`
  - Exécute les checks Soda définis dans `soda_config.yml` et `s_crime_check.yml` sur les tables de `data-db`.
  - Persiste les résultats dans la table `soda_results`.

### 3. Analyse des résultats et debugging

- **Qualité de données**
  - Consulter la table `soda_results` dans `data-db` pour voir l’historique des checks.
  - Examiner les logs de `s_soda_check` dans l’UI Airflow pour le détail des messages.

- **Suivi des chargements**
  - Logs du DAG `chicago_crimes_to_data_db` :
    - Nombre de lignes insérées / remplacées.
    - Éventuelles erreurs d’API ou de types.

- **Exploration ad hoc**
  - Interroger directement les tables `chicago_crimes` et `chicago_crimes_silver` dans `data-db` (via un client SQL) pour analyser la donnée ou affiner les seuils de checks Soda.

---

## Extension possible

- Ajouter de nouveaux checks Soda (completeness, validity, freshness, stabilité, etc.) dans `s_crime_check.yml`.
- Étendre la pipeline en :
  - créant des tables **gold** à partir du silver,
  - exposant des vues métier pour la data viz ou des dashboards BI.
- Mettre en place des alertes (e-mail, Slack, etc.) basées sur les résultats Soda ou l’état des DAGs Airflow.

