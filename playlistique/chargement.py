"""Chargement des tables Parquet dans BigQuery, puis création des vues lues par Looker.

- Dans le cloud : un job de chargement par table, directement depuis gs://<bucket>/traite/<table>/*.parquet,
  avec partition mensuelle sur `mois` et regroupement (clustering) sur les colonnes filtrées par les tableaux de bord.
- Avec l'émulateur BigQuery (Docker Compose) : les fichiers Parquet locaux sont lus avec pyarrow et insérés
  par lots, l'émulateur ne gérant pas les jobs de chargement depuis GCS.
"""

from __future__ import annotations

import datetime as dt
import decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from playlistique.config import Config

TABLES: dict[str, dict] = {
    "fait_pistes_playlists": {"partition": "mois", "cluster": ["genre_principal", "region", "type_playlist"],
                              "description": "Une ligne par morceau d'une playlist, enrichie du genre et de la région de l'artiste"},
    "dim_playlists": {"partition": "mois", "cluster": ["type_playlist"], "description": "Playlists nettoyées et typées"},
    "dim_artistes": {"cluster": ["genre_principal", "region"], "description": "Artistes, genres Spotify et pays d'origine"},
    "agg_artistes_mois": {"partition": "mois", "cluster": ["genre_principal"], "description": "Artistes les plus présents par mois"},
    "agg_genres_mois": {"partition": "mois", "cluster": ["genre"], "description": "Part de chaque genre par mois"},
    "agg_genres_region": {"cluster": ["region"], "description": "Genres par région d'origine des artistes"},
    "agg_types_playlist_mois": {"partition": "mois", "cluster": ["type_playlist"], "description": "Types de playlist par mois"},
    "agg_morceaux_tendance": {"partition": "mois", "cluster": ["artiste"], "description": "50 morceaux les plus présents par mois"},
    "qualite_nettoyage": {"description": "Lignes lues, écartées et gardées à chaque étape du nettoyage"},
}

TYPES_BQ = [
    (pa.types.is_string, "STRING"), (pa.types.is_large_string, "STRING"), (pa.types.is_boolean, "BOOL"),
    (pa.types.is_integer, "INT64"), (pa.types.is_floating, "FLOAT64"), (pa.types.is_date, "DATE"),
    (pa.types.is_timestamp, "TIMESTAMP"), (pa.types.is_decimal, "NUMERIC"),
]


def type_bq(type_arrow: pa.DataType) -> str:
    for test, nom in TYPES_BQ:
        if test(type_arrow):
            return nom
    raise ValueError(f"type Parquet non pris en charge : {type_arrow}")


def schema_bq(schema: pa.Schema):
    from google.cloud import bigquery

    return [bigquery.SchemaField(c.name, type_bq(c.type)) for c in schema]


def _json(v):
    if isinstance(v, dt.datetime):
        return v.isoformat()
    if isinstance(v, dt.date):
        return v.isoformat()
    if isinstance(v, decimal.Decimal):
        return str(v)
    return v


def client_bigquery(config: Config):
    from google.cloud import bigquery

    if config.emulateur_bigquery:
        from google.api_core.client_options import ClientOptions
        from google.auth.credentials import AnonymousCredentials

        return bigquery.Client(project=config.projet_gcp, credentials=AnonymousCredentials(),
                               client_options=ClientOptions(api_endpoint=config.emulateur_bigquery))
    return bigquery.Client(project=config.projet_gcp, location=config.localisation)


class Chargeur:
    def __init__(self, config: Config, client=None):
        self.config = config
        self.client = client or client_bigquery(config)

    def table_id(self, nom: str) -> str:
        return f"{self.config.projet_gcp}.{self.config.dataset}.{nom}"

    def preparer_dataset(self) -> None:
        from google.cloud import bigquery

        ds = bigquery.Dataset(f"{self.config.projet_gcp}.{self.config.dataset}")
        ds.location = self.config.localisation
        ds.description = "Tendances musicales issues des playlists Spotify"
        self.client.create_dataset(ds, exists_ok=True)

    def _config_table(self, nom: str):
        from google.cloud import bigquery

        regles = TABLES[nom]
        partition = bigquery.TimePartitioning(type_=bigquery.TimePartitioningType.MONTH, field=regles["partition"]) \
            if "partition" in regles else None
        return partition, regles.get("cluster")

    def charger_depuis_gcs(self, nom: str, uri: str) -> int:
        """Job de chargement BigQuery : remplace la table par le contenu des fichiers Parquet."""
        from google.cloud import bigquery

        partition, cluster = self._config_table(nom)
        job = bigquery.LoadJobConfig(source_format=bigquery.SourceFormat.PARQUET,
                                     write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
                                     time_partitioning=partition, clustering_fields=cluster,
                                     destination_table_description=TABLES[nom]["description"])
        resultat = self.client.load_table_from_uri(f"{uri.rstrip('/')}/*.parquet", self.table_id(nom), job_config=job).result()
        return int(resultat.output_rows or 0)

    def charger_depuis_fichiers(self, nom: str, dossier: str | Path, lot: int = 500) -> int:
        """Recrée la table puis insère les lignes (émulateur ou tests)."""
        from google.cloud import bigquery

        table_arrow = pq.read_table(str(dossier))
        partition, cluster = self._config_table(nom)
        table = bigquery.Table(self.table_id(nom), schema=schema_bq(table_arrow.schema))
        table.time_partitioning, table.clustering_fields = partition, cluster
        table.description = TABLES[nom]["description"]
        self.client.delete_table(self.table_id(nom), not_found_ok=True)
        self.client.create_table(table)
        lignes = [{k: _json(v) for k, v in r.items()} for r in table_arrow.to_pylist()]
        for i in range(0, len(lignes), lot):
            erreurs = self.client.insert_rows_json(self.table_id(nom), lignes[i:i + lot])
            if erreurs:
                raise RuntimeError(f"{nom} : {erreurs[:3]}")
        return len(lignes)

    def charger(self, sorties: dict[str, str]) -> dict[str, int]:
        self.preparer_dataset()
        resultats = {}
        for nom in TABLES:
            uri = sorties[nom]
            if uri.startswith("gs://") and not self.config.emulateur_bigquery:
                resultats[nom] = self.charger_depuis_gcs(nom, uri)
            else:
                resultats[nom] = self.charger_depuis_fichiers(nom, uri)
        return resultats

    def creer_vues(self, dossier_sql: str | Path) -> list[str]:
        vues = []
        for f in sorted(Path(dossier_sql).glob("*.sql")):
            requete = f.read_text(encoding="utf-8").format(projet=self.config.projet_gcp, dataset=self.config.dataset)
            self.client.query(requete).result()
            vues.append(f.stem)
        return vues
