# IL-06 : Analyse des questions Stack Overflow (Big Data)

Pipeline : **CSV -> Kafka -> Bronze (Parquet) -> Silver (Hudi) -> Gold (tendances) -> modèle MLlib -> dashboard**, orchestré par **Airflow** (DAG mensuel), stockage **MinIO** (S3). Toute la plateforme démarre avec Docker Compose.

<<<<<<< HEAD
> Pipeline execute sous Docker de bout en bout, job par job, sur 50 000 questions et 20 tags. Ce qui reste a tester (DAG complet, dashboard) est indique dans le guide pour Hasnaoui, plus bas. En cas de bug au premier lancement, copiez l'erreur exacte pour la corriger.
=======
> Projet non testé de bout en bout sous Docker au moment de sa génération : il peut y avoir de petits bugs au premier lancement. Copiez l'erreur exacte pour la corriger.
>>>>>>> 6e69644ace503229b14de0dcd0dfd608da97f7a6

## Équipe et répartition

Une couche par membre, la couche Spark est partagée entre Mariam et Hedda.

| Membre | Couche | Dossiers | Tâche commune pilotée |
|---|---|---|---|
| **Mariam Moumen** | Sources et ingestion Kafka (couche 1 et 2) ; Spark : One-vs-Rest, évaluation, streaming (tâches 4, 5, 6) | `producer/`, `data/`, `jobs/ml/train.py`, `jobs/ml/evaluate.py`, `jobs/streaming/` | `docker-compose.yml`, `run_all.sh`, cahier des charges, rapport final, dépôt Git |
| **Meskaoui Yassien** | Data Lake MinIO et Lakehouse Hudi (Bronze, Silver, Gold) | `scripts/`, `jobs/lakehouse/` | aucune (couche lourde) |
| **Mohammed Hedda** | Spark : nettoyage, requêtes SQL, features TF-IDF (tâches 1, 2, 3) | `jobs/transform/`, `jobs/sql/`, `jobs/ml/features.py` | aucune (couche la plus lourde) |
| **Mohammed Hasnaoui** | Orchestration Airflow et tableau de bord | `dags/`, `airflow/`, `dashboard/` | README et support de présentation |

### Les 6 tâches Spark

| # | Tâche | Qui | Dossier |
|---|---|---|---|
| 1 | Fonction de nettoyage `clean_questions(df)` (HTML, minuscules, titre + corps, tags en liste, doublons) | Hedda | `jobs/transform/` |
| 2 | Requêtes Spark SQL : volume par tag et par mois (Gold), classement, croissance mensuelle | Hedda | `jobs/sql/` |
| 3 | Pipeline MLlib : Tokenizer, StopWordsRemover, TF-IDF, tags les plus fréquents | Hedda | `jobs/ml/features.py` |
| 4 | One-vs-Rest multi-étiquettes : un classifieur binaire (régression logistique) par tag, seuil de probabilité | Mariam | `jobs/ml/train.py` |
| 5 | Évaluation (précision, rappel, F1) et sauvegarde du modèle dans MinIO | Mariam | `jobs/ml/evaluate.py` |
| 6 | Job Structured Streaming : lit Kafka, prédit les tags en continu | Mariam | `jobs/streaming/` |

### Qui passe quoi à qui (contrats d'interface)

| De | Vers | Ce qui est convenu |
|---|---|---|
| Mariam (producteur) | Yassien (Bronze) | Message JSON du topic `questions`, schéma dans `docs/message_schema.md` |
| Hedda (nettoyage) | Yassien (Silver) | Fonction `clean_questions(df)` : DataFrame Bronze en entrée, DataFrame propre en sortie ; clé Silver : `id` |
| Hedda (SQL) | Yassien (Gold) | Table Gold `tag`, `mois`, `nombre_questions`, écrite avec `hudi_utils.py` |
| Gold | Hasnaoui (dashboard) | Table Gold exposée par un moteur SQL (Spark Thrift Server ou copie PostgreSQL, décision en phase 2) |
| Hedda (features) | Mariam (entraînement, streaming) | Features TF-IDF, liste des tags retenus, jeu train/test et pipeline TF-IDF ajusté, déposés dans MinIO |
| Mariam (modèle) | Hasnaoui (DAG) | Script de réentraînement lançable par `spark-submit`, modèle écrit au même endroit dans MinIO |

## Préparer le projet chez soi (chaque membre)

**Chaque membre doit faire cette préparation sur son propre PC.** Les données ne sont pas dans Git : le fichier `Questions.csv` pèse 1,9 Go et GitHub refuse tout fichier de plus de 100 Mo. Le dépôt contient seulement le code, le schéma, les scripts et les réglages ; chaque PC a son propre Kafka, qu'il faut remplir.

```
 CSV (Drive) ──► data\ ──► producteur (1 commande) ──► Kafka de SON PC
```

### 1. Cloner et se placer sur la bonne branche

```powershell
git clone https://github.com/MariamMoumen1/bigdata-stackoverflow-il06
cd bigdata-stackoverflow-il06
git checkout main2
```

La couche 1 (Kafka et producteur) est sur la branche `mariam/kafka-producer`, dont `main2` est une copie identique. Tant que la pull request n'est pas fusionnée dans `main`, un clone arrive sur un `main` sans ce travail : utilisez `main2`. Une fois la fusion faite, `main` suffit.

### 2. Récupérer les données

Placer `Questions.csv` et `Tags.csv` directement dans le dossier `data\` (pas dans un sous-dossier) :

- soit depuis le lien Drive partagé par Mariam : **[LIEN_DRIVE_A_REMPLACER]**,
- soit depuis Kaggle : https://www.kaggle.com/datasets/stackoverflow/stacksample (`Answers.csv` n'est pas utilisé).

Ces fichiers sont ignorés par Git (`.gitignore`) : ne les poussez jamais.

### 3. Créer son fichier `.env`

```powershell
Copy-Item .env.example .env
```

`.env.example` est déjà réglé à 50 000 questions et 20 tags. Le fichier `.env` reste local (ignoré par Git).

### 4. Remplir son Kafka local (3 commandes)

Docker Desktop doit être démarré. Depuis le dossier du projet :

```powershell
docker compose up -d kafka
.\scripts\create_topic.ps1
docker run --rm --network bigdata-stackoverflow-il06_default -v "${PWD}:/opt/project" -e KAFKA_BOOTSTRAP=kafka:9092 -e MAX_ROWS=50000 -e PRODUCER_DELAY=0 python:3.11-slim bash -c "pip install -q pandas kafka-python && python /opt/project/producer/producer.py"
```

La dernière commande est à écrire **sur une seule ligne**. Compter 10 à 15 minutes : le script lit un CSV de 1,9 Go à travers le partage de fichiers Docker. Résultat attendu : `PRODUCER OK : 50000 messages envoyes dans le topic 'questions'`. Tout le monde obtient les mêmes 50 000 questions (échantillon reproductible, `random_state=42`).

Si Windows affiche « Docker wants to access ... Do you want to share it? », cliquer sur **Yes**.

### 5. Vérifier

```powershell
.\scripts\check_offsets.ps1     # la somme des offsets doit faire 50000
.\scripts\read_sample.ps1       # affiche 3 questions en JSON
.\scripts\describe_topic.ps1    # partitions et réplication du topic
```

### 6. Créer sa branche de travail

```powershell
git checkout -b feature/<ta-couche>
git config user.name "Ton Nom"
git config user.email "ton-email-github"
```

Branches prévues : `feature/lakehouse-hudi` (Yassien), `feature/spark-features` (Hedda), `feature/spark-ml-streaming` (Mariam, Spark), `feature/airflow-dashboard` (Hasnaoui).

## Prérequis

- Docker Desktop avec **6 Go de mémoire minimum** (Settings > Resources). Avec 2 Go seule la couche Kafka tourne.
- Git. Sous Windows : PowerShell pour les scripts `.ps1`, Git Bash ou WSL pour `run_all.sh`.
- Sur certains PC (ordinateurs d'école ou de travail), une stratégie Windows bloque les fichiers natifs de pandas : lancer alors le producteur dans Docker, comme ci-dessus, plutôt qu'avec le Python de Windows.

## Lancement de la plateforme complète

```bash
./run_all.sh
```

Le script démarre les services, crée le topic Kafka `questions` (3 partitions), envoie les questions et déclenche le DAG. Sans `Questions.csv` et `Tags.csv`, il génère de fausses données (plan B).

Ou étape par étape :

```bash
docker compose up -d --build
docker compose exec airflow python /opt/project/producer/producer.py
docker compose exec airflow airflow dags unpause stackoverflow_monthly
docker compose exec airflow airflow dags trigger stackoverflow_monthly
```

| Service | URL | Identifiants |
|---|---|---|
| Airflow | http://localhost:8080 | admin / admin |
| MinIO | http://localhost:9001 | minioadmin / minioadmin |
| Dashboard | http://localhost:8501 | - |

Le dashboard du squelette actuel est en Streamlit ; le guide prévoit Superset, choix à confirmer en phase 2 (Hasnaoui, Yassien, Mariam).

## Configuration (fichier `.env`)

- `MAX_ROWS` : nombre de questions envoyées dans Kafka (50000 pour la version finale, 500 pour un test rapide, 20000 pour la démo).
- `N_TAGS` : nombre de tags modélisés (20 ; le guide demande 20 à 50).
- `PRODUCER_DELAY` : délai en secondes entre deux messages (0 pour charger vite, 0.01 pour simuler un flux visible).
- `MINIO_USER`, `MINIO_PASSWORD` : identifiants MinIO.

Après modification de `.env` : `docker compose up -d` puis relancer le producteur et le DAG.

## Message Kafka

Un message par question, topic `questions`. Détail dans `docs/message_schema.md`.

| Champ | Type | Remarque |
|---|---|---|
| `id` | entier | identifiant de la question |
| `owner_user_id` | texte ou null | |
| `creation_date` | texte | `YYYY-MM-DD HH:MM:SS` |
| `score` | entier ou null | |
| `title` | texte | |
| `body` | texte HTML | brut, tronqué à 5000 caractères |
| `tags` | liste de textes | liste vide possible : à filtrer au nettoyage |

## Structure

- `docker-compose.yml` : Kafka (KRaft), MinIO, Airflow (avec Spark en mode local), dashboard.
- `producer/` : `producer.py` (CSV -> topic Kafka `questions`), `Dockerfile`, `requirements.txt`.
- `jobs/` : `bronze.py`, `silver.py` (upsert Hudi), `gold.py` (tendances), `train_model.py` ; à terme découpés en `transform/`, `sql/`, `ml/`, `streaming/`, `lakehouse/` selon la répartition.
- `dags/stackoverflow_dag.py` : DAG mensuel, 4 tâches.
- `dashboard/app.py` : tableau de bord.
- `scripts/` : `create_topic.ps1`, `check_offsets.ps1`, `read_sample.ps1`, `describe_topic.ps1`, `generate_fake_data.py` (données de secours).
- `docs/` : `message_schema.md`, `couche1_kafka.md`, rapport et captures de chaque couche.

## Problèmes fréquents

<<<<<<< HEAD
## Git (travail a deux)
Une branche par personne (`feat/...`), Pull Request relue par l'autre, merge dans `main`. Chacun commite avec son propre compte. Ne jamais committer les CSV (deja dans `.gitignore`).


---

## Guide pour Mohammed Hasnaoui : Airflow et tableau de bord

Ta partie : orchestration Airflow (dags/, airflow/) et tableau de bord (dashboard/).
Ce guide va du clonage du projet jusqu'a ce que tu dois faire.

### 1. Ce qui est deja fait

Le pipeline fonctionne, lance a la main, un job apres l'autre, sur **50 000 questions et 20 tags** (les valeurs du projet) :

    CSV -> Kafka -> Bronze -> Silver (Hudi) -> Gold -> modeles par tag -> predictions en continu

Les parties de Hedda (Bronze, Silver, Gold, features) et de Mariam (taches 4, 5 et 6 : entrainement, evaluation, streaming) sont terminees et testees. Resultats obtenus avec 50 000 questions et 20 tags (27 178 lignes d'entrainement) : precision 0.47, rappel 0.54, F1 0.50, AUC 0.88 en moyenne. Detail dans documentation/resultats_finaux_50000q.md.

**Ce qui n'a pas ete teste, et qui est ta partie :**
- Le DAG Airflow n'a pas ete declenche en entier : Mariam n'a lance que les jobs un par un.
- Le dashboard n'a jamais tourne chez Mariam : l'image n'a pas pu etre construite (reseau trop lent).

### 2. Cloner et demarrer

Prerequis : Docker Desktop avec 6 Go de memoire minimum (Settings > Resources), Git, environ 15 Go de disque. Clone hors d'un dossier OneDrive (OneDrive verrouille des fichiers et fait echouer Git et Docker).

    git clone https://github.com/MariamMoumen1/bigdata-stackoverflow-il06.git
    cd bigdata-stackoverflow-il06
    git checkout mariam/spark-ml-streaming
    git checkout -b hasnaoui/airflow-dashboard

Donnees : place Questions.csv et Tags.csv (Kaggle, StackSample) dans data/. Ne les commite jamais.

Fichier .env : copie .env.example (ou cree-le) avec les valeurs du projet. Enregistre-le en UTF-8 sans BOM (un BOM rend la premiere variable illisible pour Docker).

    MINIO_USER=minioadmin
    MINIO_PASSWORD=minioadmin
    MAX_ROWS=50000
    N_TAGS=20
    PRODUCER_DELAY=0

MAX_ROWS=50000 et N_TAGS=20 sont les valeurs du projet : tous les resultats de Mariam (taches 4, 5 et 6) ont ete obtenus avec elles. Le pipeline complet prend alors plusieurs dizaines de minutes (l'entrainement des 20 modeles est l'etape la plus longue) et demande 6 Go de memoire pour Docker.

Test rapide facultatif, pour verifier l'installation en quelques minutes avant le volume reel : MAX_ROWS=5000 et N_TAGS=5. Pour repasser au volume reel, remets 50000 et 20, puis recree le conteneur :

    docker compose up -d --no-build --force-recreate airflow

Demarrage :

    docker compose up -d --build
    docker compose ps
    docker compose up --no-build minio-init

minio-init cree les buckets bronze, silver et gold.

Adresses : Airflow http://localhost:8080 (admin / admin), MinIO http://localhost:9001 (minioadmin / minioadmin), dashboard http://localhost:8501. Si le port d'Airflow a ete change dans docker-compose.yml, utilise celui-la.

Au premier lancement, Spark telecharge ses paquets (Hudi, S3, Kafka) : c'est long, une seule fois. Ne lance jamais docker compose down -v : il supprime ce cache et les donnees MinIO.

### 3. Verifier que le pipeline marche chez toi

Un job a la fois, en attendant la ligne OK de chacun :

    docker compose exec airflow python /opt/project/producer/producer.py
    docker compose exec airflow bash -c "cd /opt/project/jobs && python bronze.py"
    docker compose exec airflow bash -c "cd /opt/project/jobs && python silver.py"
    docker compose exec airflow bash -c "cd /opt/project/jobs && python gold.py"
    docker compose exec airflow bash -c "cd /opt/project/jobs && python train_model.py"

Attendu avec 50 000 questions et 20 tags : le producteur envoie 50000 messages, bronze ecrit 50000 messages, et train_model affiche 20 lignes de tags puis MODELE OK. Le job d'entrainement peut rester plusieurs minutes sans rien afficher, c'est normal.

Dans MinIO (bucket gold, bouton de rafraichissement), tu dois voir : models/lr_00 a lr_19, model_metrics, models_index, ml/, top_tags, tag_trends.

Si un job est tue (Killed ou OutOfMemoryError), augmente SPARK_DRIVER_MEMORY dans docker-compose.yml, ferme d'autres programmes, ou baisse MAX_ROWS (par exemple 20000), puis repars d'un etat propre (voir plus bas).

Pour repartir de zero : supprimer le topic Kafka questions et vider les buckets bronze, silver et gold, sinon les anciennes donnees et l'ancien checkpoint du streaming se melangent aux nouveaux.

### 4. Ta partie

#### A. Declencher le DAG stackoverflow_monthly en entier dans Airflow

Mariam n'a lance que les jobs un par un, jamais le DAG. Le producteur Kafka n'est pas dans le DAG : lance-le avant (etape 3). Puis :

    docker compose exec airflow airflow dags unpause stackoverflow_monthly
    docker compose exec airflow airflow dags trigger stackoverflow_monthly

Ouvre Airflow : les 4 taches (bronze_ingest, silver_hudi, gold_trends, train_model) doivent passer au vert. Si une est rouge, ouvre ses Logs, corrige, puis relance. Note la duree de chaque tache pour le rapport.

Ameliorations possibles : retries et retry_delay sur les taches, un execution_timeout, et une tache de controle en fin de chaine (verifier que gold/model_metrics contient bien N_TAGS lignes). A decider avec l'equipe : le producteur Kafka entre-t-il dans le DAG ou reste-t-il manuel ?

Le streaming (jobs/streaming/stream_predict.py) tourne en continu, donc il n'est volontairement pas dans le DAG mensuel.

#### B. Construire le dashboard (il n'a jamais tourne chez Mariam)

    docker compose build dashboard
    docker compose up -d dashboard
    docker compose logs --tail 20 dashboard

Ouvre http://localhost:8501. Le dashboard lit gold/top_tags, tag_trends et model_metrics, et trie le tableau des metriques sur la colonne auc. Cette colonne existe, donc la lecture devrait marcher, mais c'est une lecture du code, non executee : verifie que les tendances et le tableau des 20 tags s'affichent. Si pip echoue sur le reseau pendant le build, relance la commande : Docker garde les etapes deja faites.

Ensuite, ajoute ce qui manque :
- les metriques du modele en graphique (precision, rappel, F1 et AUC par tag), a partir de gold/model_metrics ;
- les predictions du streaming (gold/streaming/predictions : tags reels, tags predits, n_correct).

Colonnes de gold/model_metrics : tag, model_path, nb_train_positifs, threshold, precision, recall, f1, auc, tp, fp, fn.
Colonnes de gold/streaming/predictions : id, title, tags, predicted_tags, n_correct, batch_id, predicted_at.

#### C. Verifier avec Mohammed et Hedda : Streamlit ou Superset ?

La repartition prevoit Superset, mais le depot contient un dashboard Streamlit (dashboard/app.py, port 8501) et aucun service Superset dans docker-compose.yml. Mets-toi d'accord avec Mohammed et Hedda avant de continuer.
- Garder Streamlit : il existe deja et lit MinIO directement. C'est l'option la plus rapide pour les soutenances.
- Passer a Superset : il faut l'ajouter a docker-compose.yml, et il ne lit pas du Parquet sur MinIO directement (il faut une couche SQL au milieu, par exemple DuckDB, Trino ou un export vers PostgreSQL). Cela n'a pas ete teste.

### 5. Quand c'est fini

- Le DAG passe entierement au vert dans Airflow, avec 50 000 questions et 20 tags.
- Le dashboard affiche les 20 tags et leurs metriques.
- Un clone neuf du depot, suivi de ce guide, redemarre le projet.

### 6. Git

Une branche par personne, Pull Request relue par un autre membre. Ne jamais commiter .env, data/*.csv, ni des reglages locaux (port, memoire) de docker-compose.yml.

### 7. Qui contacter

- Kafka, entrainement, evaluation, streaming : Mariam.
- Bronze, Silver, Gold, features : Hedda.
- Producteur et squelette du projet : Mohammed.
=======
- **`docker compose` répond « empty compose file »** : vous n'êtes pas dans le dossier du projet.
- **`error during connect ... EOF`** : le moteur Docker redémarre ; attendre « Engine running » et relancer.
- **Le producteur ne se connecte pas** : depuis un conteneur, utiliser `kafka:9092` ; depuis le PC, `localhost:29092`.
- **Port déjà utilisé** : fermer l'autre programme ou changer le port dans `docker-compose.yml`.
- **Services qui redémarrent / tâche Spark tuée (OOM)** : augmenter la mémoire de Docker Desktop (fichier `.wslconfig` : `memory=6GB`), ou baisser `MAX_ROWS`.
- **Première tâche très lente** : Spark télécharge ses dépendances (Hudi, Kafka, S3), une seule fois.
- **Logs** : `docker compose logs airflow`, ou les logs de chaque tâche dans l'interface Airflow.
- **Repartir de zéro** : `docker compose down -v` puis `./run_all.sh`.
- **Linux** : si erreur de droits sur le dossier monté, lancer `sudo chmod -R a+rw .` dans le projet.

## Git (travail à quatre)

- Le dépôt est celui de Mariam ; les trois autres sont collaborateurs (Settings, Collaborators) et acceptent l'invitation.
- `main` contient uniquement du code qui fonctionne et se démontre. Une branche par couche, fusion par pull request relue par un autre membre.
- Chacun règle `git config user.name` et `user.email` avec son propre compte : la contribution individuelle est notée d'après l'historique Git. Aucun commit au nom d'un autre.
- Commits petits et fréquents, avec un message clair (« Ajout du producteur Kafka avec débit réglable »). `git pull` avant de travailler, `git push` en fin de séance.
- Ne jamais pousser : `.env`, `Questions.csv`, `Tags.csv` ni aucun fichier de plus de 100 Mo (déjà dans `.gitignore`).
- En fin de projet : capture de GitHub, Insights, Contributors pour le rapport.

## Démonstration (ordre prévu)

1. Mariam lance `docker compose up` et montre que tous les services sont démarrés.
2. Mariam lance le producteur et montre les questions qui arrivent dans le topic.
3. Yassien montre MinIO et la table Silver, puis réinjecte une question modifiée : pas de doublon.
4. Hedda exécute la requête Spark SQL du Gold ; Mariam montre l'évaluation du modèle et le streaming qui prédit les tags d'une question écrite en direct.
5. Hasnaoui déclenche le DAG de démonstration, puis montre le tableau de bord mis à jour.

Plan B : échantillon réduit de données pour un démarrage rapide, et vidéo de la démo enregistrée la veille.
>>>>>>> 6e69644ace503229b14de0dcd0dfd608da97f7a6
