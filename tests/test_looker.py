"""Cohérence de la couche Looker : colonnes des vues LookML présentes dans BigQuery, champs du tableau de bord définis."""

import re
from pathlib import Path

import pytest

LOOKER = Path(__file__).resolve().parent.parent / "looker"


def _vues() -> dict[str, dict]:
    vues = {}
    for f in (LOOKER / "views").glob("*.view.lkml"):
        texte = f.read_text(encoding="utf-8")
        nom = re.search(r"^view: (\w+)", texte, re.M).group(1)
        champs = set(re.findall(r"^\s*(?:dimension|measure): (\w+)", texte, re.M))
        for groupe, corps in re.findall(r"^\s*dimension_group: (\w+) \{(.*?)\}", texte, re.M | re.S):
            cadres = re.search(r"timeframes: \[(.*?)\]", corps).group(1)
            champs |= {f"{groupe}_{c.strip()}" for c in cadres.split(",")}
        vues[nom] = {"table": re.search(r"@\{dataset\}\.(\w+)`", texte).group(1),
                     "colonnes": set(re.findall(r"\$\{TABLE\}\.(\w+)", texte)), "champs": champs}
    return vues


def _explores() -> dict[str, str]:
    """alias utilisable dans un champ -> vue LookML."""
    modele = (LOOKER / "playlistique.model.lkml").read_text(encoding="utf-8")
    alias = {}
    for nom, corps in re.findall(r"^explore: (\w+) \{(.*?)^\}", modele, re.M | re.S):
        alias[re.search(r"view_name: (\w+)", corps).group(1) if "view_name" in corps else nom] = \
            re.search(r"from: (\w+)", corps).group(1)
        for j, vue in re.findall(r"join: (\w+) \{\s*from: (\w+)", corps):
            alias[j] = vue
    return alias


@pytest.fixture(scope="module")
def colonnes(tables):
    import duckdb

    from tests.test_vues import SQL_VUES, sqlglot

    _, sorties = tables
    c = duckdb.connect()
    c.execute("CREATE SCHEMA t")
    for nom, dossier in sorties.items():
        c.execute(f"CREATE VIEW t.{nom} AS SELECT * FROM read_parquet('{dossier}/*.parquet')")
    for f in sorted(SQL_VUES.glob("*.sql")):
        bq = f.read_text(encoding="utf-8").format(projet="p", dataset="t").replace("`p.t.", "`t.")
        c.execute(sqlglot.transpile(bq, read="bigquery", write="duckdb")[0])
    objets = [r[0] for r in c.execute("SELECT table_name FROM information_schema.tables WHERE table_schema = 't'").fetchall()]
    return {o: {d[0] for d in c.execute(f"SELECT * FROM t.{o} LIMIT 0").description} for o in objets}


def test_colonnes_des_vues_lookml(colonnes):
    for nom, v in _vues().items():
        assert v["table"] in colonnes, nom
        manquantes = v["colonnes"] - colonnes[v["table"]]
        assert not manquantes, f"{nom} : {manquantes}"


def test_champs_du_tableau_de_bord():
    vues, alias = _vues(), _explores()
    tableau = (LOOKER / "dashboards" / "tendances_musicales.dashboard.lookml").read_text(encoding="utf-8")
    references = set(re.findall(r"\b([a-z_]+)\.([a-z_]+)\b", tableau)) - {("dashboards", "next")}
    assert references
    for a, champ in references:
        assert a in alias, a
        assert champ in vues[alias[a]]["champs"], f"{a}.{champ}"
    for explore in re.findall(r"explore: (\w+)", tableau):
        assert explore in alias or explore in {e for e in alias.values()}, explore
