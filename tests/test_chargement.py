import datetime as dt

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from playlistique.chargement import TABLES, Chargeur, schema_bq, type_bq
from tests.conftest import config_test


class FauxJob:
    def __init__(self, lignes=0):
        self.output_rows = lignes

    def result(self):
        return self


class FauxBigQuery:
    def __init__(self):
        self.appels, self.lignes, self.tables = [], {}, {}

    def create_dataset(self, ds, exists_ok=False):
        self.appels.append(("dataset", ds.dataset_id, ds.location))

    def delete_table(self, table_id, not_found_ok=False):
        self.appels.append(("suppression", table_id))

    def create_table(self, table):
        self.tables[table.table_id] = table

    def insert_rows_json(self, table_id, lignes):
        self.lignes.setdefault(table_id, []).extend(lignes)
        return []

    def load_table_from_uri(self, uri, table_id, job_config=None):
        self.appels.append(("chargement", uri, table_id, job_config))
        return FauxJob(42)

    def query(self, requete):
        self.appels.append(("requete", requete))
        return FauxJob()


def test_types():
    assert type_bq(pa.string()) == "STRING" and type_bq(pa.int64()) == "INT64" and type_bq(pa.date32()) == "DATE"
    assert type_bq(pa.timestamp("us", tz="UTC")) == "TIMESTAMP" and type_bq(pa.bool_()) == "BOOL"
    with pytest.raises(ValueError):
        type_bq(pa.list_(pa.string()))
    assert [f.field_type for f in schema_bq(pa.schema([("a", pa.float64())]))] == ["FLOAT64"]


def test_chargement_depuis_gcs_partitionne_et_regroupe(tmp_path):
    client = FauxBigQuery()
    c = Chargeur(config_test(tmp_path, bucket="b"), client=client)
    sorties = {nom: f"gs://b/traite/{nom}" for nom in TABLES}
    lignes = c.charger(sorties)
    assert lignes["fait_pistes_playlists"] == 42
    jobs = {a[2].split(".")[-1]: a for a in client.appels if a[0] == "chargement"}
    _, uri, table_id, job = jobs["fait_pistes_playlists"]
    assert uri == "gs://b/traite/fait_pistes_playlists/*.parquet" and table_id == "projet-test.tendances.fait_pistes_playlists"
    assert job.source_format == "PARQUET" and job.write_disposition == "WRITE_TRUNCATE"
    assert job.time_partitioning.field == "mois" and job.time_partitioning.type_ == "MONTH"
    assert job.clustering_fields == ["genre_principal", "region", "type_playlist"]
    assert jobs["dim_artistes"][3].time_partitioning is None


def test_chargement_depuis_fichiers_pour_l_emulateur(tmp_path):
    dossier = tmp_path / "agg_genres_mois"
    dossier.mkdir()
    pq.write_table(pa.table({"mois": [dt.date(2017, 1, 1)] * 3, "genre": ["pop", "rock", "jazz"], "apparitions": [5, 3, 1],
                             "part_mois": [0.55, 0.33, 0.12]}), dossier / "part-0.parquet")
    client = FauxBigQuery()
    c = Chargeur(config_test(tmp_path, emulateur_bigquery="http://bigquery:9050"), client=client)
    assert c.charger_depuis_fichiers("agg_genres_mois", dossier, lot=2) == 3
    table = client.tables["agg_genres_mois"]
    assert [f.field_type for f in table.schema] == ["DATE", "STRING", "INT64", "FLOAT64"]
    assert table.time_partitioning.field == "mois" and table.clustering_fields == ["genre"]
    assert client.lignes["projet-test.tendances.agg_genres_mois"][0] == {"mois": "2017-01-01", "genre": "pop", "apparitions": 5,
                                                                       "part_mois": 0.55}


def test_creation_des_vues(tmp_path):
    from playlistique.pipeline import SQL_VUES

    client = FauxBigQuery()
    vues = Chargeur(config_test(tmp_path), client=client).creer_vues(SQL_VUES)
    assert vues == ["v_preferences_regionales", "v_saisonnalite_types", "v_tendance_genres", "v_top_artistes_annee"]
    requetes = [a[1] for a in client.appels if a[0] == "requete"]
    assert all("`projet-test.tendances." in r and "{" not in r for r in requetes)
