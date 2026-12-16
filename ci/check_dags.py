"""CI check: every DAG file must load without errors."""
import sys

from airflow.dag_processing.dagbag import DagBag

bag = DagBag(dag_folder="dags")

if bag.import_errors:
    for path, error in bag.import_errors.items():
        print(f"IMPORT ERROR in {path}:\n{error}")
    sys.exit(1)

expected = {"cricket_recent_matches", "cricket_ipl_history"}
missing = expected - set(bag.dags)
if missing:
    print(f"Missing DAGs: {sorted(missing)}")
    sys.exit(1)

for dag_id, dag in sorted(bag.dags.items()):
    print(f"OK  {dag_id}: {len(dag.tasks)} tasks")
