"""Lac de données : zones brut/ et traite/ dans un bucket Google Cloud Storage, ou sur le disque en mode local.

Organisation :
  brut/mpd/mpd.slice.<début>-<fin>.json        fichiers du Million Playlist Dataset, tels que reçus
  brut/referentiels/artistes_spotify.json      réponses de l'API Web Spotify
  brut/referentiels/artistes_pays.csv          pays d'origine des artistes
  traite/<table>/part-*.parquet                tables produites par PySpark, chargées ensuite dans BigQuery

Le client google-cloud-storage lit STORAGE_EMULATOR_HOST : le même code parle au vrai GCS ou à fake-gcs-server.
"""

from __future__ import annotations

import shutil
from pathlib import Path

from playlistique.config import Config


class Stockage:
    def __init__(self, config: Config, client=None):
        self.config = config
        self._client = client

    @property
    def client(self):
        if self._client is None:
            from google.cloud import storage

            if self.config.emulateur_gcs:
                from google.auth.credentials import AnonymousCredentials

                self._client = storage.Client(project=self.config.projet_gcp, credentials=AnonymousCredentials())
            else:
                self._client = storage.Client(project=self.config.projet_gcp)
        return self._client

    def uri(self, chemin: str) -> str:
        """Adresse d'un chemin du lac, lisible par Spark (gs:// sur Dataproc) ou chemin local."""
        if self.config.mode_local:
            return str(Path(self.config.dossier_local, chemin).resolve())
        return f"gs://{self.config.bucket}/{chemin}"

    def preparer(self) -> None:
        if self.config.mode_local:
            Path(self.config.dossier_local).mkdir(parents=True, exist_ok=True)
            return
        if self.client.lookup_bucket(self.config.bucket) is None:
            self.client.create_bucket(self.config.bucket, location=self.config.localisation)

    def deposer(self, source: str | Path, prefixe: str) -> list[str]:
        """Copie récursivement un dossier local sous `prefixe` ; renvoie les chemins déposés."""
        source = Path(source)
        fichiers = sorted(p for p in source.rglob("*") if p.is_file())
        deposes = []
        for f in fichiers:
            cle = f"{prefixe.rstrip('/')}/{f.relative_to(source).as_posix()}"
            if self.config.mode_local:
                cible = Path(self.config.dossier_local, cle)
                cible.parent.mkdir(parents=True, exist_ok=True)
                if f.resolve() != cible.resolve():
                    shutil.copyfile(f, cible)
            else:
                self.client.bucket(self.config.bucket).blob(cle).upload_from_filename(str(f))
            deposes.append(cle)
        return deposes

    def lister(self, prefixe: str) -> list[str]:
        if self.config.mode_local:
            racine = Path(self.config.dossier_local)
            return sorted(p.relative_to(racine).as_posix() for p in (racine / prefixe).rglob("*") if p.is_file())
        return sorted(b.name for b in self.client.list_blobs(self.config.bucket, prefix=prefixe))

    def telecharger(self, prefixe: str, destination: str | Path) -> Path:
        """Ramène un préfixe du bucket sur le disque (Spark local ne lit pas gs:// sans connecteur)."""
        destination = Path(destination)
        if self.config.mode_local:
            return Path(self.config.dossier_local, prefixe)
        for cle in self.lister(prefixe):
            cible = destination / cle
            cible.parent.mkdir(parents=True, exist_ok=True)
            self.client.bucket(self.config.bucket).blob(cle).download_to_filename(str(cible))
        return destination / prefixe
