from pyspark.sql import functions as F

from playlistique import transformation as tr


def test_nom_et_type_de_playlist(spark):
    df = spark.createDataFrame([("  Chill Vibes 🔥",), ("GYM ",), ("Summer Road Trip",), ("THROWBACKS",), ("my playlist",)], "n string")
    lignes = df.select(tr.normaliser_nom(F.col("n")).alias("nom")).withColumn("type", tr.type_playlist(F.col("nom"))).collect()
    assert [(r["nom"], r["type"]) for r in lignes] == [
        ("chill vibes", "detente"), ("gym", "sport"), ("summer road trip", "saison"), ("throwbacks", "nostalgie"),
        ("my playlist", "autre")]


def test_region(spark):
    df = spark.createDataFrame([("SN",), ("FR",), ("KR",), (None,), ("AU",)], "p string")
    assert [r[0] for r in df.select(tr.region(F.col("p"))).collect()] == ["Afrique", "Europe", "Asie", "Inconnue", "Autre"]


def test_nettoyage_retrouve_les_defauts_du_manifeste(jeu, tables):
    _, m = jeu
    t, _ = tables
    q = {r["indicateur"]: r["valeur"] for r in t["qualite_nettoyage"].collect()}
    assert q["playlists_lues"] == m.playlists
    assert q["playlists_reexportees"] == m.playlists_reexportees
    assert q["dates_hors_periode"] == m.dates_hors_periode
    assert q["uri_invalides"] == m.uri_invalides
    assert q["durees_invalides"] == m.durees_invalides
    assert q["doublons_pistes"] == m.doublons_pistes
    assert q["playlists_gardees"] == m.playlists - m.playlists_reexportees - m.dates_hors_periode
    assert t["dim_playlists"].select("pid").distinct().count() == q["playlists_gardees"]
    assert t["fait_pistes_playlists"].count() == q["pistes_gardees"]


def test_pistes_uniques_et_valides(tables):
    t, _ = tables
    fait = t["fait_pistes_playlists"]
    assert fait.groupBy("pid", "track_uri").count().filter("count > 1").count() == 0
    assert fait.filter((F.col("duree_ms") <= 0) | ~F.col("track_uri").startswith("spotify:track:")).count() == 0
    bornes = fait.agg(F.min("mois"), F.max("mois")).first()
    assert str(bornes[0]) >= "2010-01-01" and str(bornes[1]) <= "2017-10-01"


def test_parts_des_genres(tables):
    t, _ = tables
    sommes = t["agg_genres_mois"].groupBy("mois").agg(F.sum("part_mois").alias("s")).collect()
    assert all(abs(r["s"] - 1) < 0.01 for r in sommes)
    regions = t["agg_genres_region"].groupBy("region").agg(F.sum("part_region").alias("s")).collect()
    assert all(abs(r["s"] - 1) < 0.01 for r in regions)


def test_tendances_simulees_retrouvees(tables):
    t, _ = tables
    g = t["agg_genres_mois"].withColumn("annee", F.year("mois"))
    part = {(r["annee"], r["genre"]): r["p"] for r in g.groupBy("annee", "genre").agg(
        (F.sum("apparitions")).alias("p")).collect()}
    total = {a: sum(v for (an, _), v in part.items() if an == a) for a in (2012, 2017)}
    afro = [part.get((a, "afrobeats"), 0) / total[a] for a in (2012, 2017)]
    rock = [part.get((a, "rock"), 0) / total[a] for a in (2012, 2017)]
    assert afro[1] > afro[0] * 2
    assert rock[1] < rock[0]
    noel = t["agg_genres_mois"].filter("genre = 'christmas'").withColumn("m", F.month("mois")) \
        .groupBy(F.col("m").isin(11, 12).alias("fin_annee")).agg(F.sum("apparitions").alias("n")).collect()
    n = {r["fin_annee"]: r["n"] for r in noel}
    assert n[True] > 5 * n.get(False, 0)


def test_classements(tables):
    t, _ = tables
    assert t["agg_morceaux_tendance"].groupBy("mois").count().filter("count > 50").count() == 0
    premier = t["agg_artistes_mois"].filter("rang = 1").groupBy("mois").count()
    assert premier.count() == t["agg_artistes_mois"].select("mois").distinct().count()
    tendance = t["agg_morceaux_tendance"].first()
    assert tendance["croissance"] == tendance["apparitions"] - tendance["apparitions_mois_precedent"]


def test_ecriture_parquet(tables):
    _, sorties = tables
    from pathlib import Path

    assert set(sorties) == {"fait_pistes_playlists", "dim_playlists", "dim_artistes", "agg_artistes_mois", "agg_genres_mois",
                            "agg_genres_region", "agg_types_playlist_mois", "agg_morceaux_tendance", "qualite_nettoyage"}
    assert all(list(Path(c).glob("*.parquet")) for c in sorties.values())
