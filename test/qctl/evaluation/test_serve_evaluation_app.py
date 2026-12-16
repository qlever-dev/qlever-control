import argparse

import pytest

from qctl.config import parse_command_line
from qctl.evaluation.serve_evaluation_app import ServeEvaluationAppCommand
from qlever.qlever_main import execute_command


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
