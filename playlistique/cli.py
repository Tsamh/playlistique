"""Ligne de commande : playlistique <generer|deposer|publier-code|transformer|charger|tout>."""

from __future__ import annotations

import argparse
import os
import socket
import time

from playlistique import config as cfg
from playlistique import pipeline


def attendre_services(services: str, delai: float = 90) -> None:
    """Attend que les émulateurs (hôte:port, séparés par des virgules) acceptent les connexions."""
    for service in filter(None, (s.strip() for s in services.split(","))):
        hote, port = service.rsplit(":", 1)
        limite = time.monotonic() + delai
        while True:
            try:
                socket.create_connection((hote, int(port)), timeout=2).close()
                break
            except OSError:
                if time.monotonic() > limite:
                    raise SystemExit(f"service injoignable : {service}")
                time.sleep(1)


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(prog="playlistique", description="Tendances musicales à partir des playlists Spotify")
    sous = p.add_subparsers(dest="commande", required=True)
    sous.add_parser("generer", help="jeu simulé au format du Million Playlist Dataset, déposé dans la zone brute")
    d = sous.add_parser("deposer", help="dépose le vrai jeu (dossier avec mpd/ et referentiels/) dans la zone brute")
    d.add_argument("dossier")
    sous.add_parser("publier-code", help="dépose le job PySpark et le paquet zippé dans gs://<bucket>/code/ pour Dataproc")
    sous.add_parser("transformer", help="nettoyage, enrichissement et agrégations PySpark")
    sous.add_parser("charger", help="chargement BigQuery des tables de la zone traitée et création des vues")
    sous.add_parser("tout", help="les quatre étapes à la suite")
    a = p.parse_args(argv)
    attendre_services(os.environ.get("ATTENTE_SERVICES", ""))
    c = cfg.charger()
    if a.commande == "generer":
        pipeline.afficher(pipeline.generer(c))
    elif a.commande == "deposer":
        pipeline.afficher({"fichiers": pipeline.deposer(c, a.dossier)})
    elif a.commande == "publier-code":
        pipeline.afficher({"fichiers": pipeline.publier_code(c)})
    elif a.commande == "transformer":
        sorties, qualite = pipeline.transformer(c)
        pipeline.afficher({"sorties": sorties, "qualite": qualite})
    elif a.commande == "charger":
        pipeline.afficher(pipeline.charger(c, pipeline.sorties_attendues(c)))
    else:
        pipeline.afficher(pipeline.tout(c))


if __name__ == "__main__":
    main()
