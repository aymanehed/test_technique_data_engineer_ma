from taxi_pipeline import dag


def test_tasks_order():
    order = ["ingest_bronze", "bronze_to_silver", "silver_to_gold", "load_postgres"]
    assert set(dag.task_ids) == set(order)
    for task_id, next_task_id in zip(order, order[1:], strict=False):
        assert dag.get_task(task_id).downstream_task_ids == {next_task_id}


def test_one_run_at_a_time():
    assert dag.catchup
    assert dag.max_active_runs == 1
