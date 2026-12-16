import argparse
from statistics import geometric_mean, mean, median

import pytest

from qctl.config import parse_command_line
from qctl.evaluation.serve_evaluation_app import (
    ServeEvaluationAppCommand,
    create_json_data,
    get_performance_data,
)
from qlever.commands.benchmark_queries import (
    get_result_yml_query_record,
    write_query_records_to_result_file,
)
from qlever.qlever_main import execute_command


@pytest.fixture
def query_record(tmp_path):
    """
    Create query results with the function that `benchmark-queries` uses, so
    that the tests have the real format.
    """
    result_file = tmp_path / "result.tsv"
    result_file.write_text("?s\n<a>\n")
    error = {"short": "Timeout", "long": "The query took too long"}

    def create_query_record(client_time, failed=False):
        return get_result_yml_query_record(
            name="All subjects",
            description="",
            query="SELECT ?s WHERE { ?s ?p ?o }",
            client_time=client_time,
            result=error if failed else str(result_file),
            result_size=None if failed else 1,
            max_result_size=10,
            accept_header="text/tab-separated-values",
            server_restarted=False,
        )

    return create_query_record


def test_command_is_called_without_an_engine(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(
        "sys.argv", ["qctl", "serve-evaluation-app", "--port", "9000"]
    )

    args = parse_command_line()

    assert args.command == "serve-evaluation-app"
    assert isinstance(args.command_object, ServeEvaluationAppCommand)
    assert args.port == 9000


def test_undeclared_argument_gives_hint(caplog):
    args = argparse.Namespace(
        command="serve-evaluation-app",
        command_object=ServeEvaluationAppCommand(),
    )

    with pytest.raises(SystemExit):
        execute_command(args)

    assert "in `qctl/evaluation/serve_evaluation_app.py` at" in caplog.text


# With a timeout of 10 s, the failed query counts as 20 s, and as 100 s in
# `gmeanTime10`.
def test_failed_query_counts_as_multiple_of_timeout(query_record):
    queries = [query_record(2), query_record(4), query_record(8, failed=True)]

    data = get_performance_data({"timeout": 10, "queries": queries})

    assert data["ameanTime"] == mean([2, 4, 20])
    assert data["medianTime"] == median([2, 4, 20])
    assert data["gmeanTime2"] == geometric_mean([2, 4, 20])
    assert data["gmeanTime10"] == geometric_mean([2, 4, 100])


def test_queries_are_grouped_by_runtime(query_record):
    queries = [
        query_record(1),
        query_record(1.1),
        query_record(5),
        query_record(5.1),
        query_record(0.1, failed=True),
    ]

    data = get_performance_data({"timeout": 10, "queries": queries})

    assert data["under1s"] == 20
    assert data["between1to5s"] == 40
    assert data["over5s"] == 20
    assert data["failed"] == 20


def test_result_files_are_grouped_by_dataset_and_engine(
    tmp_path, query_record
):
    for file_name, client_time in [
        ("olympics.qlever.results.yaml", 1),
        ("olympics.oxigraph.results.yaml", 2),
        # Skipped, because the name has no engine.
        ("olympics.results.yaml", 3),
    ]:
        write_query_records_to_result_file(
            {"timeout": 10, "queries": [query_record(client_time)]},
            tmp_path / file_name,
        )

    data = create_json_data(tmp_path, "Title")["performance_data"]

    assert list(data) == ["olympics"]
    assert set(data["olympics"]) == {"qlever", "oxigraph"}
    assert data["olympics"]["qlever"]["medianTime"] == 1
    assert data["olympics"]["oxigraph"]["medianTime"] == 2
