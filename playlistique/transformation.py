"""Nettoyage, enrichissement et agrégations PySpark.

Entrée  : zone brut/ (fichiers mpd.slice.*.json et référentiels des artistes).
Sortie  : un dossier Parquet par table dans la zone traite/, chargé ensuite dans BigQuery.

Le même module tourne en local (tests, Docker) et sur Dataproc Serverless, où les chemins sont des gs://.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

DEBUT_PERIODE, FIN_PERIODE = "2010-01-01", "2017-11-01"  # période couverte par le Million Playlist Dataset
DUREE_MAX_MS = 3 * 3600 * 1000

# Règles appliquées dans l'ordre sur le nom normalisé : la première qui correspond donne le type.
TYPES_PLAYLIST = [
    ("saison", r"\b(christmas|xmas|noel|summer|winter|halloween|spring)\b"),
    ("sport", r"\b(workout|gym|running|run|cardio|pump up|lifting|fitness)\b"),
    ("fete", r"\b(party|turn up|pregame|dance|club|lit)\b"),
    ("route", r"\b(road ?trip|drive|driving|car)\b"),
    ("detente", r"\b(chill|relax|study|sleep|calm|focus)\b"),
    ("nostalgie", r"\b(throwbacks?|old school|oldies|90s|80s|2000s)\b"),
    ("humeur", r"\b(happy|sad|feels|mood|love songs?)\b"),
]

REGIONS = {
    "Afrique": ["NG", "GH", "SN", "CI", "ML", "CM", "ZA", "KE", "MA", "CD"],
    "Europe": ["FR", "GB", "DE", "NL", "SE", "ES", "IT", "BE", "NO", "IE"],
    "Amérique du Nord": ["US", "CA"],
    "Amérique latine": ["PR", "CO", "MX", "BR", "AR", "CU", "JM", "DO"],
    "Asie": ["KR", "JP", "IN", "CN", "PH"],
}

PISTE = T.StructType([
    T.StructField("pos", T.LongType()), T.StructField("artist_name", T.StringType()),
    T.StructField("track_uri", T.StringType()), T.StructField("artist_uri", T.StringType()),
    T.StructField("track_name", T.StringType()), T.StructField("album_uri", T.StringType()),
    T.StructField("duration_ms", T.LongType()), T.StructField("album_name", T.StringType()),
])
PLAYLIST = T.StructType([
    T.StructField("name", T.StringType()), T.StructField("collaborative", T.StringType()),
    T.StructField("pid", T.LongType()), T.StructField("modified_at", T.LongType()),
    T.StructField("num_tracks", T.LongType()), T.StructField("num_albums", T.LongType()),
    T.StructField("num_followers", T.LongType()), T.StructField("num_edits", T.LongType()),
    T.StructField("duration_ms", T.LongType()), T.StructField("num_artists", T.LongType()),
    T.StructField("description", T.StringType()), T.StructField("tracks", T.ArrayType(PISTE)),
])
SLICE = T.StructType([
    T.StructField("info", T.MapType(T.StringType(), T.StringType())),
    T.StructField("playlists", T.ArrayType(PLAYLIST)),
])


def normaliser_nom(colonne):
    """minuscules, sans emoji ni ponctuation, espaces réduits : '  Chill Vibes 🔥' -> 'chill vibes'."""
    c = F.lower(colonne)
    c = F.regexp_replace(c, r"[^\p{L}\p{N}&' ]+", " ")
    return F.trim(F.regexp_replace(c, r"\s+", " "))


def type_playlist(nom_normalise):
    expr = None
    for type_, motif in TYPES_PLAYLIST:
        expr = F.when(nom_normalise.rlike(motif), type_) if expr is None else expr.when(nom_normalise.rlike(motif), type_)
    return expr.otherwise("autre")


def region(pays):
    expr = None
    for nom, codes in REGIONS.items():
        cond = pays.isin(codes)
        expr = F.when(cond, nom) if expr is None else expr.when(cond, nom)
    return F.when(pays.isNull(), "Inconnue").otherwise(expr.otherwise("Autre"))


def lire_playlists(spark: SparkSession, chemin_mpd: str) -> DataFrame:
    brut = spark.read.schema(SLICE).option("multiLine", True).json(chemin_mpd.rstrip("/") + "/mpd.slice.*.json")
    return brut.select(F.explode("playlists").alias("p"), F.input_file_name().alias("fichier")).select("p.*", "fichier")


def nettoyer_playlists(playlists: DataFrame) -> tuple[DataFrame, dict[str, int]]:
    """Garde la version la plus récente de chaque pid et écarte les dates hors de la période du jeu."""
    total = playlists.count()
    w = Window.partitionBy("pid").orderBy(F.col("modified_at").desc(), F.col("fichier").desc())
    uniques = playlists.withColumn("_r", F.row_number().over(w)).filter("_r = 1").drop("_r")
    n_uniques = uniques.count()
    datees = uniques.withColumn("date_modification", F.timestamp_seconds("modified_at"))
    dans_periode = (F.col("date_modification") >= F.lit(DEBUT_PERIODE).cast("timestamp")) & \
                   (F.col("date_modification") < F.lit(FIN_PERIODE).cast("timestamp"))
    gardees = datees.filter(dans_periode)
    n_gardees = gardees.count()
    nom = normaliser_nom(F.col("name"))
    propres = gardees.select(
        "pid", F.trim("name").alias("nom"), nom.alias("nom_normalise"), type_playlist(nom).alias("type_playlist"),
        (F.lower("collaborative") == "true").alias("collaborative"), "date_modification",
        F.trunc("date_modification", "month").alias("mois"), F.col("num_followers").alias("abonnes"),
        F.col("num_edits").alias("modifications"), F.col("description"), "tracks",
    )
    return propres, {"playlists_lues": total, "playlists_reexportees": total - n_uniques,
                     "dates_hors_periode": n_uniques - n_gardees}


def extraire_pistes(playlists: DataFrame) -> tuple[DataFrame, dict[str, int]]:
    pistes = playlists.select("pid", "mois", "type_playlist", "abonnes", F.explode("tracks").alias("t")).select(
        "pid", "mois", "type_playlist", "abonnes", F.col("t.pos").alias("position"),
        F.trim("t.track_uri").alias("track_uri"), F.trim("t.track_name").alias("morceau"),
        F.trim("t.artist_uri").alias("artist_uri"), F.trim("t.artist_name").alias("artiste"),
        F.trim("t.album_uri").alias("album_uri"), F.trim("t.album_name").alias("album"),
        F.col("t.duration_ms").alias("duree_ms"),
    )
    total = pistes.count()
    uri_ok = F.coalesce(F.col("track_uri").rlike(r"^spotify:track:[0-9A-Za-z]{22}$"), F.lit(False)) & \
        F.coalesce(F.col("artist_uri").rlike(r"^spotify:artist:[0-9A-Za-z]{22}$"), F.lit(False))
    valides_uri = pistes.filter(uri_ok)
    n_uri = valides_uri.count()
    valides = valides_uri.filter((F.col("duree_ms") > 0) & (F.col("duree_ms") <= DUREE_MAX_MS))
    n_duree = valides.count()
    w = Window.partitionBy("pid", "track_uri").orderBy("position")
    uniques = valides.withColumn("_r", F.row_number().over(w)).filter("_r = 1").drop("_r")
    n_final = uniques.count()
    return uniques, {"pistes_lues": total, "uri_invalides": total - n_uri, "durees_invalides": n_uri - n_duree,
                     "doublons_pistes": n_duree - n_final, "pistes_gardees": n_final}


def lire_artistes(spark: SparkSession, chemin_referentiels: str) -> DataFrame:
    racine = chemin_referentiels.rstrip("/")
    api = spark.read.option("multiLine", True).json(f"{racine}/artistes_spotify.json") \
        .select(F.explode("artists").alias("a")).select(
            F.col("a.uri").alias("artist_uri"), F.col("a.name").alias("nom_spotify"), F.col("a.genres").alias("genres"),
            F.col("a.popularity").cast("long").alias("popularite"), F.col("a.followers.total").cast("long").alias("abonnes_spotify"))
    pays = spark.read.option("header", True).csv(f"{racine}/artistes_pays.csv") \
        .select("artist_uri", F.upper(F.trim("country")).alias("pays")).dropDuplicates(["artist_uri"])
    return api.dropDuplicates(["artist_uri"]).join(pays, "artist_uri", "left").select(
        "artist_uri", "nom_spotify", F.array_join("genres", ", ").alias("genres"),
        F.coalesce(F.element_at("genres", 1), F.lit("inconnu")).alias("genre_principal"),
        "pays", region(F.col("pays")).alias("region"), "popularite", "abonnes_spotify")


def construire_tables(spark: SparkSession, chemin_brut: str) -> dict[str, DataFrame]:
    racine = chemin_brut.rstrip("/")
    playlists, q1 = nettoyer_playlists(lire_playlists(spark, f"{racine}/mpd"))
    playlists = playlists.cache()
    pistes, q2 = extraire_pistes(playlists)
    artistes = lire_artistes(spark, f"{racine}/referentiels").cache()

    fait = pistes.join(F.broadcast(artistes.select("artist_uri", "genre_principal", "pays", "region")), "artist_uri", "left") \
        .withColumn("genre_principal", F.coalesce("genre_principal", F.lit("inconnu"))) \
        .withColumn("region", F.coalesce("region", F.lit("Inconnue"))).cache()
    q2["pistes_sans_pays"] = fait.filter(F.col("pays").isNull()).count()
    q2["pistes_sans_genre"] = fait.filter(F.col("genre_principal") == "inconnu").count()

    stats = fait.groupBy("pid").agg(F.count("*").alias("nb_pistes"), F.countDistinct("artist_uri").alias("nb_artistes"),
                                    F.countDistinct("album_uri").alias("nb_albums"),
                                    F.round(F.sum("duree_ms") / 60000, 1).alias("duree_min"))
    dim_playlists = playlists.drop("tracks").join(stats, "pid", "left").na.fill(0, ["nb_pistes", "nb_artistes", "nb_albums"])

    dim_artistes = fait.groupBy("artist_uri").agg(F.first("artiste", ignorenulls=True).alias("artiste")) \
        .join(artistes, "artist_uri", "left").select(
            "artist_uri", F.coalesce("artiste", "nom_spotify").alias("artiste"), "genres",
            F.coalesce("genre_principal", F.lit("inconnu")).alias("genre_principal"), "pays",
            F.coalesce("region", F.lit("Inconnue")).alias("region"), "popularite", "abonnes_spotify")

    par_mois = Window.partitionBy("mois")
    artistes_mois = fait.groupBy("mois", "artist_uri", "artiste", "genre_principal").agg(
        F.count("*").alias("apparitions"), F.countDistinct("pid").alias("playlists")) \
        .withColumn("rang", F.rank().over(Window.partitionBy("mois").orderBy(F.desc("apparitions"), "artiste")))

    genres_mois = fait.groupBy("mois", F.col("genre_principal").alias("genre")).agg(F.count("*").alias("apparitions")) \
        .withColumn("part_mois", F.round(F.col("apparitions") / F.sum("apparitions").over(par_mois), 4))

    genres_region = fait.groupBy("region", F.col("genre_principal").alias("genre")).agg(
        F.count("*").alias("apparitions"), F.countDistinct("artist_uri").alias("artistes")) \
        .withColumn("part_region", F.round(F.col("apparitions") / F.sum("apparitions").over(Window.partitionBy("region")), 4))

    types_mois = dim_playlists.groupBy("mois", "type_playlist").agg(
        F.count("*").alias("playlists"), F.round(F.avg("nb_pistes"), 1).alias("pistes_moyennes"),
        F.round(F.avg("abonnes"), 2).alias("abonnes_moyens"), F.round(F.avg("duree_min"), 1).alias("duree_moyenne_min"))

    morceaux = fait.groupBy("mois", "track_uri", "morceau", "artiste").agg(F.count("*").alias("apparitions"))
    precedent = morceaux.select(F.add_months("mois", 1).alias("mois"), "track_uri",
                                F.col("apparitions").alias("apparitions_mois_precedent"))
    tendance = morceaux.join(precedent, ["mois", "track_uri"], "left") \
        .na.fill(0, ["apparitions_mois_precedent"]) \
        .withColumn("croissance", F.col("apparitions") - F.col("apparitions_mois_precedent")) \
        .withColumn("rang", F.row_number().over(Window.partitionBy("mois").orderBy(F.desc("apparitions"), F.desc("croissance"),
                                                                                   "track_uri"))) \
        .filter("rang <= 50")

    q = {**q1, **q2, "playlists_gardees": dim_playlists.count(), "artistes": dim_artistes.count()}
    qualite = spark.createDataFrame([(k, int(v)) for k, v in q.items()], "indicateur string, valeur long")

    return {
        "fait_pistes_playlists": fait.drop("abonnes"),
        "dim_playlists": dim_playlists,
        "dim_artistes": dim_artistes,
        "agg_artistes_mois": artistes_mois,
        "agg_genres_mois": genres_mois,
        "agg_genres_region": genres_region,
        "agg_types_playlist_mois": types_mois,
        "agg_morceaux_tendance": tendance,
        "qualite_nettoyage": qualite,
    }


def ecrire(tables: dict[str, DataFrame], chemin_traite: str) -> dict[str, str]:
    sorties = {}
    for nom, df in tables.items():
        cible = f"{chemin_traite.rstrip('/')}/{nom}"
        df.coalesce(4 if nom.startswith("fait") else 1).write.mode("overwrite").parquet(cible)
        sorties[nom] = cible
    return sorties


def main(argv: list[str] | None = None) -> None:
    """Point d'entrée du job Spark (spark-submit ou Dataproc Serverless) : <zone brute> <zone traitée>."""
    import argparse
    import json

    from playlistique.spark import session

    p = argparse.ArgumentParser(description="Transformation PySpark des playlists")
    p.add_argument("brut")
    p.add_argument("traite")
    a = p.parse_args(argv)
    spark = session()
    tables = construire_tables(spark, a.brut)
    ecrire(tables, a.traite)
    print(json.dumps({r["indicateur"]: r["valeur"] for r in tables["qualite_nettoyage"].collect()}))


if __name__ == "__main__":
    main()
