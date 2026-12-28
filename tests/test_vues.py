"""Les vues BigQuery sont traduites en DuckDB par sqlglot et exécutées sur les tables Parquet produites par Spark."""

from pathlib import Path

import duckdb
import pytest
import sqlglot

from playlistique.pipeline import SQL_VUES


@pytest.fixture(scope="module")
def con(tables):
    _, sorties = tables
    c = duckdb.connect()
    c.execute("CREATE SCHEMA t")
    for nom, dossier in sorties.items():
        c.execute(f"CREATE VIEW t.{nom} AS SELECT * FROM read_parquet('{dossier}/*.parquet')")
    for f in sorted(SQL_VUES.glob("*.sql")):
        bq = f.read_text(encoding="utf-8").format(projet="p", dataset="t").replace("`p.t.", "`t.")
        c.execute(sqlglot.transpile(bq, read="bigquery", write="duckdb")[0])
    return c


def test_toutes_les_vues_s_executent(con):
    for f in SQL_VUES.glob("*.sql"):
        assert con.execute(f"SELECT COUNT(*) FROM t.{Path(f).stem}").fetchone()[0] > 0


def test_top_artistes(con):
    assert con.execute("SELECT MAX(rang) FROM t.v_top_artistes_annee").fetchone()[0] <= 20
    assert con.execute("SELECT COUNT(DISTINCT annee) FROM t.v_top_artistes_annee").fetchone()[0] >= 7


def test_evolution_annuelle(con):
    ligne = con.execute("""SELECT part_mois, part_annee_precedente, evolution_points FROM t.v_tendance_genres
                           WHERE part_annee_precedente IS NOT NULL LIMIT 1""").fetchone()
    assert round((ligne[0] - ligne[1]) * 100, 2) == pytest.approx(ligne[2])


def test_saisonnalite(con):
    parts = con.execute("SELECT mois_annee, SUM(part_mois_annee) FROM t.v_saisonnalite_types GROUP BY 1").fetchall()
    assert len(parts) == 12 and all(abs(p - 1) < 0.01 for _, p in parts)
    assert con.execute("SELECT COUNT(*) FROM t.v_preferences_regionales WHERE region = 'Inconnue'").fetchone()[0] == 0
