# playlistique

**Les tendances musicales lues dans des milliers de playlists Spotify** : quels genres montent, quels artistes
dominent, ce que préfère chaque région et comment les playlists changent avec les saisons.

Le nom mêle *playlist* et *statistique*.

Le pipeline part des fichiers du **Spotify Million Playlist Dataset** déposés dans **Google Cloud Storage**. **PySpark**
les nettoie, les enrichit avec les genres et le pays des artistes, puis calcule les agrégats. Les tables partent ensuite
dans **BigQuery**, partitionnées par mois, où **Looker** les lit pour un tableau de bord interactif. **Cloud Composer**
orchestre le tout chaque semaine. En local, Docker Compose remplace Google Cloud par des émulateurs.

## Le besoin

Une plateforme de streaming veut mieux recommander et mieux cibler ses campagnes. Pour ça, elle doit savoir :

- quels **artistes** et **morceaux** reviennent le plus dans les playlists, mois après mois ;
- quels **genres** gagnent ou perdent du terrain, et de combien de points sur un an ;
- quelles **préférences régionales** se dessinent (afrobeats et mbalax en Afrique de l'Ouest, reggaeton en Amérique latine...) ;
- comment les **types de playlist** (sport, fête, détente, route, saison...) varient au fil de l'année.

## Architecture

```
  Million Playlist Dataset        API Web Spotify (genres)      pays d'origine des artistes
  mpd.slice.*.json                artistes_spotify.json         artistes_pays.csv
            \                               |                            /
             +------------------------------+---------------------------+
                                            |
                         Google Cloud Storage  gs://<bucket>/brut/
                                            |
                      PySpark (Dataproc Serverless / Spark local)
         lecture JSON multi-lignes -> nettoyage -> enrichissement -> agrégations
                                            |
                         Google Cloud Storage  gs://<bucket>/traite/<table>/*.parquet
                                            |
                 BigQuery  dataset tendances_musicales (partition mensuelle + clustering)
                         tables fait_, dim_, agg_ et vues v_ pour les tableaux de bord
                                            |
                         Looker : modèle LookML et tableau de bord "Tendances musicales"

   Cloud Composer (Airflow 2), chaque lundi à 5 h :
   attendre_slices -> transformer_pyspark -> charger_bigquery -> creer_vues_looker -> controler_qualite
```

## Technologies

| Étape | Choix | Pourquoi |
|---|---|---|
| Lac de données | **Google Cloud Storage** (fake-gcs-server en local) | zones `brut/`, `traite/` et `code/` ; le client Python suit `STORAGE_EMULATOR_HOST`, le même code parle au vrai GCS ou à l'émulateur |
| Transformation | **PySpark 3.5** | 1 000 fichiers JSON imbriqués, 66 millions de lignes une fois les morceaux dépliés : un travail pour Spark, en local comme sur **Dataproc Serverless** |
| Entrepôt | **Google BigQuery** (émulateur goccy en local) | chargement direct des Parquet depuis GCS, partition par mois et regroupement sur genre, région et type de playlist pour lire moins de données |
| Visualisation | **Looker** (LookML) | modèle versionné avec le code : explores, mesures, tableau de bord avec filtres par période, région et type de playlist |
| Orchestration | **Google Cloud Composer** (Airflow 2.10, fournisseur Google) | capteur sur les nouvelles slices, batch Dataproc, chargement, vues et contrôle qualité dans BigQuery |
| Tests | **pytest**, **sqlglot** + **DuckDB** | les vues BigQuery et la requête de contrôle sont traduites en DuckDB et exécutées sur les vraies sorties Spark |
| Déploiement | **Docker Compose** | GCS, BigQuery et le job PySpark sur un poste, sans compte Google Cloud |

## Les données

### Spotify Million Playlist Dataset

Un million de playlists créées par des utilisateurs américains entre janvier 2010 et octobre 2017, réparties en 1 000
fichiers `mpd.slice.<début>-<fin>.json` de 1 000 playlists. Chaque playlist donne son nom, sa date de dernière
modification, son nombre d'abonnés et la liste de ses morceaux (URI, titre, artiste, album, durée). Le jeu se
télécharge après inscription sur AIcrowd et se dépose tel quel :

```bash
playlistique deposer chemin/vers/le/jeu     # dossier contenant mpd/ et referentiels/
```

Le jeu ne donne **ni genre ni pays**. Deux référentiels complètent les artistes :

- `artistes_spotify.json` : les réponses de l'API Web Spotify (`GET /v1/artists`), avec les genres et la popularité ;
- `artistes_pays.csv` : le pays d'origine de chaque artiste (champ *area* de MusicBrainz).

### Jeu simulé

Pour tout lancer sans inscription, `playlistique/generateur.py` produit des fichiers **au format exact** du jeu, avec
des tendances connues : l'afrobeats, le reggaeton et la k-pop montent, le rock et le jazz reculent, les playlists de
Noël se concentrent en novembre et décembre, celles d'été et de route en juin, juillet et août. Il glisse aussi les
défauts des vraies données et les compte dans un `manifeste.json`, ce qui permet de vérifier que le nettoyage les
retrouve **tous, au nombre près**.

## Le nettoyage (PySpark)

| Étape | Règle | Indicateur dans `qualite_nettoyage` |
|---|---|---|
| Playlists exportées deux fois | on garde la version la plus récente de chaque `pid` | `playlists_reexportees` |
| Dates hors période | `modified_at` doit tomber entre janvier 2010 et octobre 2017 | `dates_hors_periode` |
| URI invalides | `spotify:track:` et `spotify:artist:` suivis de 22 caractères (les fichiers locaux `spotify:local:` sont écartés) | `uri_invalides` |
| Durées invalides | durée strictement positive et inférieure à 3 heures | `durees_invalides` |
| Doublons | un même morceau deux fois dans une playlist : la première position est gardée | `doublons_pistes` |
| Artistes sans référentiel | genre `inconnu` ou région `Inconnue`, la ligne est gardée | `pistes_sans_genre`, `pistes_sans_pays` |

Les noms de playlist sont normalisés (minuscules, sans emoji ni ponctuation, espaces réduits) puis classés en
**8 types** par mots-clés : `saison`, `sport`, `fete`, `route`, `detente`, `nostalgie`, `humeur` et `autre`. Les pays
sont regroupés en régions : Afrique, Europe, Amérique du Nord, Amérique latine, Asie.

## Les tables BigQuery

| Table | Contenu | Partition | Regroupement |
|---|---|---|---|
| `fait_pistes_playlists` | une ligne par morceau d'une playlist, avec genre, pays et région de l'artiste | mois | genre, région, type de playlist |
| `dim_playlists` | playlists nettoyées : type, abonnés, nombre de morceaux, d'artistes, durée | mois | type de playlist |
| `dim_artistes` | artistes, genres Spotify, pays, région, popularité | | genre, région |
| `agg_artistes_mois` | apparitions et rang de chaque artiste par mois | mois | genre |
| `agg_genres_mois` | part de chaque genre par mois | mois | genre |
| `agg_genres_region` | genres par région d'origine des artistes | | région |
| `agg_types_playlist_mois` | nombre, taille et abonnés moyens par type de playlist et par mois | mois | type de playlist |
| `agg_morceaux_tendance` | les 50 morceaux les plus présents de chaque mois et leur croissance sur le mois précédent | mois | artiste |
| `qualite_nettoyage` | lignes lues, écartées et gardées à chaque étape | | |

Les vues de `sql/vues/` préparent les questions du tableau de bord :

- `v_tendance_genres` : part d'un genre comparée au même mois de l'année précédente, en points ;
- `v_top_artistes_annee` : les 20 artistes les plus présents de chaque année ;
- `v_preferences_regionales` : rang de chaque genre dans chaque région ;
- `v_saisonnalite_types` : poids de chaque type de playlist selon le mois de l'année.

## Looker

Le dossier `looker/` est un projet LookML complet, à relier à un dépôt Git depuis Looker :

- `manifest.lkml` : constantes `projet` et `dataset` ;
- `playlistique.model.lkml` : connexion BigQuery, explore `pistes` (faits joints aux playlists et aux artistes) et un
  explore par vue, cache rafraîchi quand un nouveau mois arrive ;
- `views/` : dimensions, mesures (apparitions, playlists, morceaux, artistes, parts) et lien vers chaque morceau sur Spotify ;
- `dashboards/tendances_musicales.dashboard.lookml` : indicateurs clés, part des genres dans le temps, évolution sur un
  an, artistes et morceaux en vogue, carte de chaleur des préférences régionales, saisonnalité, qualité du nettoyage,
  le tout filtrable par période, région et type de playlist.

Un test vérifie que chaque colonne citée dans le LookML existe bien dans les tables produites et que chaque champ du
tableau de bord est défini dans le modèle.

## Démarrage

### En local, sans Docker

```bash
python -m venv .venv && source .venv/bin/activate      # Windows : .venv\Scripts\activate
pip install -r requirements-dev.txt && pip install -e .
cp .env.example .env                                   # laisser GCS_BUCKET vide : tout reste dans donnees/
playlistique generer                                   # jeu simulé dans donnees/brut/
playlistique transformer                               # Parquet dans donnees/traite/
```

Java 11 ou 17 est nécessaire pour PySpark.

### Avec Docker Compose

```bash
docker compose up --build
```

Le conteneur `pipeline` attend les émulateurs, crée le bucket, génère le jeu, le transforme avec PySpark, dépose les
Parquet dans le bucket puis remplit l'émulateur BigQuery (port 9050) et crée les vues. Une étape seule :
`docker compose run --rm pipeline transformer`.

### Sur Google Cloud

```bash
gcloud auth application-default login
gcloud storage buckets create gs://<bucket> --location=EU
# .env : GCP_PROJET, GCS_BUCKET, émulateurs vides
playlistique deposer chemin/vers/le/jeu        # ou playlistique generer
playlistique publier-code                      # job PySpark et paquet zippé dans gs://<bucket>/code/
```

Dans Cloud Composer, installer le paquet `playlistique` (paquets PyPI de l'environnement), définir les variables
d'environnement `GCP_PROJET`, `GCS_BUCKET`, `BQ_DATASET`, `DATAPROC_REGION`, puis copier
`orchestration/dags/playlistique_dag.py` dans le dossier `dags/` du bucket de l'environnement. Le DAG
`playlistique_tendances` tourne chaque lundi à 5 h (heure de Dakar) :

1. `attendre_slices` attend les fichiers `brut/mpd/mpd.slice.*` dans le bucket ;
2. `transformer_pyspark` lance un batch **Dataproc Serverless** sur les zones `gs://` ;
3. `charger_bigquery` charge chaque table depuis ses Parquet (remplacement complet, partitions et regroupement) ;
4. `creer_vues_looker` crée ou remplace les vues ;
5. `controler_qualite` échoue si aucune playlist n'est gardée ou si plus de 5 % des morceaux lus sont invalides.

## Ce que montre le jeu simulé

Sur 4 000 playlists et environ 130 000 morceaux, le tableau de bord fait ressortir :

- **la montée des genres afro et latins** : l'afrobeats passe de 5,9 % des apparitions en 2012 à 20,7 % en 2017 et le
  reggaeton de 8,0 % à 19,5 %, quand le rock tombe de 7,9 % à 1,8 % et la pop de 20,7 % à 9,1 % ;
- **des préférences régionales nettes** : afrobeats en tête des artistes africains (53 % de leurs apparitions), pop en
  Europe, hip hop en Amérique du Nord ;
- **une saisonnalité forte** : les playlists de saison sont dix fois plus nombreuses en juin, juillet, novembre et
  décembre que le reste de l'année.

## Tests

```bash
pytest -q          # 28 tests, environ 25 secondes
ruff check .
```

Ils couvrent le format du jeu simulé, chaque règle de nettoyage (les défauts du manifeste sont retrouvés au nombre
près), le classement des playlists, les parts qui somment à 100 %, les tendances attendues, l'écriture Parquet, le
chargement BigQuery (job depuis GCS ou insertion pour l'émulateur, partitions, regroupement, schéma), l'exécution des
vues et de la requête de contrôle, la cohérence du LookML et la chaîne complète. Le DAG est chargé et vérifié quand
Airflow et son fournisseur Google sont installés.

## Structure

```
playlistique/
  config.py           paramètres (.env)
  generateur.py       jeu simulé au format du Million Playlist Dataset
  stockage.py         zones du lac : GCS ou disque
  spark.py            session Spark locale ou Dataproc
  transformation.py   nettoyage, enrichissement, agrégations PySpark
  chargement.py       BigQuery : tables partitionnées, chargement, vues
  pipeline.py, cli.py enchaînement des étapes et ligne de commande
sql/vues/             vues BigQuery pour Looker
looker/               projet LookML : modèle, vues, tableau de bord
orchestration/        DAG Cloud Composer et fichier principal du batch Dataproc
tests/
```

## Pistes d'amélioration

- Interroger l'API Web Spotify (par lots de 50 artistes) pour construire le référentiel des genres à partir des URI du jeu.
- Charger en incrémental, partition par partition, au lieu de remplacer chaque table.
- Ajouter une recommandation simple de morceaux à partir des cooccurrences dans les playlists.
