"""La requête de contrôle du DAG, traduite en DuckDB, passe sur un nettoyage sain et échoue au-delà de 5 % de rejets."""

import re
from pathlib import Path

import duckdb
import sqlglot

DAG = (Path(__file__).resolve().parent.parent / "orchestration" / "dags" / "playlistique_dag.py").read_text(encoding="utf-8")


def _controle(valeurs: dict) -> bool:
    sql = re.search(r'SQL_CONTROLE = f"""(.*?)"""', DAG, re.S).group(1).replace("{QUALITE}", "q")
    c = duckdb.connect()
    c.execute("CREATE TABLE q (indicateur VARCHAR, valeur BIGINT)")
    c.executemany("INSERT INTO q VALUES (?, ?)", list(valeurs.items()))
    return c.execute(sqlglot.transpile(sql, read="bigquery", write="duckdb")[0]).fetchone()[0]


def test_controle_qualite():
    base = {"playlists_gardees": 900, "pistes_lues": 10_000, "uri_invalides": 20, "durees_invalides": 30}
    assert _controle(base) is True
    assert _controle({**base, "uri_invalides": 600}) is False
    assert _controle({**base, "playlists_gardees": 0}) is False
