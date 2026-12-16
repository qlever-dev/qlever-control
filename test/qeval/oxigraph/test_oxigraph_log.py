import pytest

from qeval.oxigraph.commands.log import LogCommand


# `podman logs` reads `-n` as `--names`, so the number of lines has to be
# passed with `--tail`, which both container systems understand.
@pytest.mark.parametrize("system", ["docker", "podman"])
def test_oxigraph_log_shows_last_lines_of_container(
    mock_command, parse_args, system
):
    module = "qeval.oxigraph.commands.log"
    run_command = mock_command(module, "run_command")
    mock_command(
        "qlever.containerize.Containerize", "is_running"
    ).return_value = True
    command = LogCommand()
    args = parse_args(
        command,
        [
            "--name",
            "olympics",
            "--system",
            system,
            "--server-container",
            "olympics.oxigraph",
            "--no-follow",
        ],
        engine="oxigraph",
    )

    assert command.execute(args)

    run_command.assert_called_once_with(
        f"{system} logs --tail 20 olympics.oxigraph",
        show_output=True,
        show_stderr=True,
    )
