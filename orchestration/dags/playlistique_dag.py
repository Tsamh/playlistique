"""DAG Cloud Composer : nouvelles slices dans GCS -> batch PySpark Dataproc Serverless -> BigQuery -> vues -> contrôle.

Variables d'environnement de l'environnement Composer : GCP_PROJET, GCS_BUCKET, BQ_DATASET, BQ_LOCALISATION,
DATAPROC_REGION et, au besoin, DATAPROC_COMPTE_SERVICE. Le paquet playlistique s'installe dans Composer
(paquets PyPI de l'environnement) et son code Spark est publié dans gs://<bucket>/code/ par `playlistique publier-code`.
"""

from __future__ import annotations

import os

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.operators.bigquery import BigQueryCheckOperator
from airflow.providers.google.cloud.operators.dataproc import DataprocCreateBatchOperator
from airflow.providers.google.cloud.sensors.gcs import GCSObjectsWithPrefixExistenceSensor

PROJET = os.environ.get("GCP_PROJET", "playlistique")
BUCKET = os.environ.get("GCS_BUCKET", "playlistique-lac")
DATASET = os.environ.get("BQ_DATASET", "tendances_musicales")
LOCALISATION = os.environ.get("BQ_LOCALISATION", "EU")
REGION = os.environ.get("DATAPROC_REGION", "europe-west1")
COMPTE_SERVICE = os.environ.get("DATAPROC_COMPTE_SERVICE")

QUALITE = f"`{PROJET}.{DATASET}.qualite_nettoyage`"
# Échec si aucune playlist n'est gardée ou si plus de 5 % des pistes lues sont écartées comme invalides.
SQL_CONTROLE = f"""
SELECT
  (SELECT valeur FROM {QUALITE} WHERE indicateur = 'playlists_gardees') > 0
  AND (SELECT SUM(valeur) FROM {QUALITE} WHERE indicateur IN ('uri_invalides', 'durees_invalides'))
      <= 0.05 * (SELECT valeur FROM {QUALITE} WHERE indicateur = 'pistes_lues')
"""


def batch_spark() -> dict:
    batch = {
        "pyspark_batch": {
            "main_python_file_uri": f"gs://{BUCKET}/code/job_transformation.py",
            "python_file_uris": [f"gs://{BUCKET}/code/playlistique.zip"],
            "args": [f"gs://{BUCKET}/brut", f"gs://{BUCKET}/traite"],
        },
        "runtime_config": {"version": "2.2", "properties": {"spark.sql.session.timeZone": "UTC"}},
        "labels": {"pipeline": "playlistique"},
    }
    if COMPTE_SERVICE:
        batch["environment_config"] = {"execution_config": {"service_account": COMPTE_SERVICE}}
    return batch


def _config():
    from playlistique.config import charger

    os.environ.setdefault("GCP_PROJET", PROJET)
    os.environ.setdefault("GCS_BUCKET", BUCKET)
    os.environ.setdefault("BQ_DATASET", DATASET)
    return charger()


def charger_bigquery() -> dict:
    from playlistique.chargement import Chargeur
    from playlistique.pipeline import sorties_attendues

    config = _config()
    return Chargeur(config).charger(sorties_attendues(config))


def creer_vues() -> list[str]:
    from playlistique.chargement import Chargeur
    from playlistique.pipeline import SQL_VUES

    return Chargeur(_config()).creer_vues(SQL_VUES)


with DAG(
    dag_id="playlistique_tendances",
    description="Tendances musicales des playlists Spotify : GCS, PySpark, BigQuery, Looker",
    schedule="0 5 * * 1",
    start_date=pendulum.datetime(2026, 12, 1, tz="Africa/Dakar"),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "data", "retries": 2, "retry_delay": pendulum.duration(minutes=10)},
    tags=["spotify", "pyspark", "bigquery", "looker"],
) as dag:
    attendre = GCSObjectsWithPrefixExistenceSensor(
        task_id="attendre_slices", bucket=BUCKET, prefix="brut/mpd/mpd.slice.", mode="reschedule",
        poke_interval=600, timeout=6 * 3600)
    transformer = DataprocCreateBatchOperator(
        task_id="transformer_pyspark", project_id=PROJET, region=REGION, batch=batch_spark(),
        batch_id="playlistique-{{ ds_nodash }}-{{ ti.try_number }}")
    charger = PythonOperator(task_id="charger_bigquery", python_callable=charger_bigquery)
    vues = PythonOperator(task_id="creer_vues_looker", python_callable=creer_vues)
    controler = BigQueryCheckOperator(task_id="controler_qualite", sql=SQL_CONTROLE, use_legacy_sql=False,
                                      location=LOCALISATION)

    attendre >> transformer >> charger >> vues >> controler
