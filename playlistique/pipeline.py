"""Enchaînement des étapes : zone brute -> PySpark -> zone traitée -> BigQuery -> vues Looker."""

from __future__ import annotations

import json
import tempfile
from pathlib import Path

from playlistique import generateur
from playlistique.config import Config
from playlistique.stockage import Stockage

RACINE = Path(__file__).resolve().parent.parent
SQL_VUES = RACINE / "sql" / "vues"


def generer(config: Config, stockage: Stockage | None = None) -> dict:
    """Produit un jeu simulé au format du Million Playlist Dataset et le dépose dans la zone brute."""
    stockage = stockage or Stockage(config)
    stockage.preparer()
    with tempfile.TemporaryDirectory() as tmp:
        manifeste = generateur.generer(tmp, config.nb_slices, config.taille_slice, config.graine)
        stockage.deposer(tmp, "brut")
    return manifeste.vers_dict()


def deposer(config: Config, dossier: str | Path, stockage: Stockage | None = None) -> int:
    """Dépose le vrai jeu (dossier contenant mpd/ et referentiels/) dans la zone brute."""
    stockage = stockage or Stockage(config)
    stockage.preparer()
    return len(stockage.deposer(dossier, "brut"))


def publier_code(config: Config, stockage: Stockage | None = None) -> list[str]:
    """Dépose dans code/ le fichier principal du batch Dataproc et le paquet playlistique zippé."""
    import zipfile

    stockage = stockage or Stockage(config)
    stockage.preparer()
    paquet = Path(__file__).resolve().parent
    with tempfile.TemporaryDirectory() as tmp:
        dossier = Path(tmp, "code")
        dossier.mkdir()
        with zipfile.ZipFile(dossier / "playlistique.zip", "w", zipfile.ZIP_DEFLATED) as z:
            for f in sorted(paquet.rglob("*.py")):
                z.write(f, f.relative_to(paquet.parent).as_posix())
        (dossier / "job_transformation.py").write_bytes((RACINE / "orchestration" / "job_transformation.py").read_bytes())
        return stockage.deposer(dossier, "code")


def transformer(config: Config, stockage: Stockage | None = None, spark=None) -> tuple[dict[str, str], dict[str, int]]:
    """Job PySpark en local. Avec un bucket, la zone brute est ramenée sur le disque puis la zone traitée renvoyée."""
    from playlistique import transformation
    from playlistique.spark import session

    stockage = stockage or Stockage(config)
    spark = spark or session()
    travail = Path(config.dossier_local).resolve()
    brut = stockage.uri("brut") if config.mode_local else str(stockage.telecharger("brut", travail))
    traite = stockage.uri("traite") if config.mode_local else str(travail / "traite")
    tables = transformation.construire_tables(spark, brut)
    sorties = transformation.ecrire(tables, traite)
    qualite = {r["indicateur"]: r["valeur"] for r in tables["qualite_nettoyage"].collect()}
    if not config.mode_local:
        stockage.deposer(traite, "traite")
        if not config.emulateur_bigquery:
            sorties = {nom: stockage.uri(f"traite/{nom}") for nom in sorties}
    return sorties, qualite


def charger(config: Config, sorties: dict[str, str], chargeur=None) -> dict:
    from playlistique.chargement import Chargeur

    chargeur = chargeur or Chargeur(config)
    lignes = chargeur.charger(sorties)
    return {"lignes": lignes, "vues": chargeur.creer_vues(SQL_VUES)}


def sorties_attendues(config: Config) -> dict[str, str]:
    """Emplacement des tables déjà transformées : gs:// dans le cloud, disque en local ou avec l'émulateur."""
    from playlistique.chargement import TABLES

    if not config.mode_local and not config.emulateur_bigquery:
        return {nom: f"gs://{config.bucket}/traite/{nom}" for nom in TABLES}
    return {nom: str(Path(config.dossier_local, "traite", nom).resolve()) for nom in TABLES}


def tout(config: Config) -> dict:
    manifeste = generer(config)
    sorties, qualite = transformer(config)
    resultat = charger(config, sorties)
    return {"manifeste": manifeste, "qualite": qualite, **resultat}


def afficher(objet) -> None:
    print(json.dumps(objet, indent=2, ensure_ascii=False, default=str))
