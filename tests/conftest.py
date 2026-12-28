import os

import pytest

from playlistique.config import Config

os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")


def config_test(dossier, **kw) -> Config:
    base = dict(projet_gcp="projet-test", bucket="", dataset="tendances", localisation="EU", dossier_local=str(dossier),
                emulateur_bigquery=None, emulateur_gcs=None, nb_slices=2, taille_slice=400, graine=7)
    base.update(kw)
    return Config(**base)


@pytest.fixture(scope="session")
def spark():
    from playlistique.spark import session

    s = session("tests", partitions=2)
    yield s
    s.stop()


@pytest.fixture(scope="session")
def jeu(tmp_path_factory):
    """Jeu simulé déposé dans la zone brute locale, transformé une seule fois pour toute la session."""
    from playlistique import generateur

    racine = tmp_path_factory.mktemp("lac")
    manifeste = generateur.generer(racine / "brut", nb_slices=2, taille_slice=400, graine=7)
    return racine, manifeste


@pytest.fixture(scope="session")
def tables(spark, jeu):
    from playlistique import transformation

    racine, _ = jeu
    t = transformation.construire_tables(spark, str(racine / "brut"))
    sorties = transformation.ecrire(t, str(racine / "traite"))
    return t, sorties
