"""Paramètres lus dans l'environnement (fichier .env accepté)."""

from __future__ import annotations

import os
from dataclasses import dataclass

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:  # pragma: no cover
    pass


@dataclass(frozen=True)
class Config:
    projet_gcp: str
    bucket: str
    dataset: str
    localisation: str
    dossier_local: str
    emulateur_bigquery: str | None
    emulateur_gcs: str | None
    nb_slices: int
    taille_slice: int
    graine: int

    @property
    def mode_local(self) -> bool:
        """Sans bucket, tout reste sur le disque (zones brut/ et traite/ du dossier local)."""
        return not self.bucket


def charger() -> Config:
    e = os.environ.get
    return Config(
        projet_gcp=e("GCP_PROJET", "playlistique-local"),
        bucket=e("GCS_BUCKET", ""),
        dataset=e("BQ_DATASET", "tendances_musicales"),
        localisation=e("BQ_LOCALISATION", "EU"),
        dossier_local=e("DOSSIER_DONNEES", "donnees"),
        emulateur_bigquery=e("BIGQUERY_EMULATOR_HOST") or None,
        emulateur_gcs=e("STORAGE_EMULATOR_HOST") or None,
        nb_slices=int(e("NB_SLICES", "4")),
        taille_slice=int(e("TAILLE_SLICE", "1000")),
        graine=int(e("GRAINE", "18")),
    )
