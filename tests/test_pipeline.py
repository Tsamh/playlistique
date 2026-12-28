import json
import zipfile

from playlistique import cli, pipeline
from playlistique.stockage import Stockage
from tests.conftest import config_test
from tests.test_chargement import FauxBigQuery
from tests.test_stockage import FauxGCS


def test_publier_code_pour_dataproc(tmp_path):
    client = FauxGCS()
    deposes = pipeline.publier_code(config_test(tmp_path, bucket="lac"), Stockage(config_test(tmp_path, bucket="lac"), client))
    assert deposes == ["code/job_transformation.py", "code/playlistique.zip"]
    archive = tmp_path / "p.zip"
    archive.write_bytes(client.depot["code/playlistique.zip"])
    noms = zipfile.ZipFile(archive).namelist()
    assert "playlistique/transformation.py" in noms and "playlistique/spark.py" in noms


def test_sorties_attendues(tmp_path):
    assert pipeline.sorties_attendues(config_test(tmp_path, bucket="lac"))["dim_artistes"] == "gs://lac/traite/dim_artistes"
    emu = pipeline.sorties_attendues(config_test(tmp_path, bucket="lac", emulateur_bigquery="http://bq:9050"))
    assert emu["dim_artistes"].endswith("traite/dim_artistes") and not emu["dim_artistes"].startswith("gs://")


def test_chaine_complete_en_local(tmp_path, spark):
    config = config_test(tmp_path / "lac", nb_slices=1, taille_slice=150)
    manifeste = pipeline.generer(config)
    assert manifeste["playlists"] == 150
    sorties, qualite = pipeline.transformer(config, spark=spark)
    assert qualite["playlists_lues"] == 150
    client = FauxBigQuery()
    from playlistique.chargement import Chargeur

    resultat = pipeline.charger(config, sorties, Chargeur(config, client=client))
    assert resultat["lignes"]["qualite_nettoyage"] == len(qualite)
    assert len(resultat["vues"]) == 4


def test_cli_generer(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("DOSSIER_DONNEES", str(tmp_path))
    monkeypatch.setenv("GCS_BUCKET", "")
    monkeypatch.setenv("NB_SLICES", "1")
    monkeypatch.setenv("TAILLE_SLICE", "20")
    cli.main(["generer"])
    assert json.loads(capsys.readouterr().out)["playlists"] == 20
    assert (tmp_path / "brut" / "mpd" / "mpd.slice.0-19.json").exists()


def test_attente_des_services():
    import socket

    import pytest

    serveur = socket.socket()
    serveur.bind(("127.0.0.1", 0))
    serveur.listen()
    cli.attendre_services(f"127.0.0.1:{serveur.getsockname()[1]}", delai=2)
    port_libre = serveur.getsockname()[1]
    serveur.close()
    with pytest.raises(SystemExit):
        cli.attendre_services(f"127.0.0.1:{port_libre}", delai=1)
