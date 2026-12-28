"""Session Spark : locale pour le poste de travail et les tests, fournie par Dataproc dans le cloud."""

from __future__ import annotations

import os


def session(nom: str = "playlistique", partitions: int = 8):
    from pyspark.sql import SparkSession

    constructeur = SparkSession.builder.appName(nom).config("spark.sql.session.timeZone", "UTC") \
        .config("spark.sql.shuffle.partitions", str(partitions)).config("spark.ui.enabled", "false")
    if not os.environ.get("SPARK_MASTER") and not os.environ.get("DATAPROC_IMAGE_VERSION"):
        # Poste isolé ou conteneur sans nom d'hôte résolu : Spark écoute sur la boucle locale.
        os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
        constructeur = constructeur.master("local[*]").config("spark.driver.host", "127.0.0.1") \
            .config("spark.driver.bindAddress", "127.0.0.1")
    spark = constructeur.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
