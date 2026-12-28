from pathlib import Path

import pytest

pytest.importorskip("airflow.providers.google")

DAGS = Path(__file__).resolve().parent.parent / "orchestration" / "dags"


@pytest.fixture(scope="module")
def dag():
    from airflow.models import DagBag

    sac = DagBag(dag_folder=str(DAGS), include_examples=False)
    assert sac.import_errors == {}
    return sac.get_dag("playlistique_tendances")


def test_enchainement(dag):
    assert [t.task_id for t in dag.topological_sort()] == [
        "attendre_slices", "transformer_pyspark", "charger_bigquery", "creer_vues_looker", "controler_qualite"]
    assert dag.catchup is False and dag.max_active_runs == 1


def test_batch_dataproc(dag):
    batch = dag.get_task("transformer_pyspark").batch["pyspark_batch"]
    assert batch["main_python_file_uri"].endswith("/code/job_transformation.py")
    assert batch["args"][0].endswith("/brut") and batch["args"][1].endswith("/traite")
    assert dag.get_task("attendre_slices").mode == "reschedule"
