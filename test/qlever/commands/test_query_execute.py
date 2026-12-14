from __future__ import annotations

import shlex
from unittest.mock import MagicMock

from qlever.commands.query import QueryCommand


# Test that `--predefined-query num-triples` sends the query that counts all
# triples.
def test_execute_predefined_query_num_triples(mock_command):
    # No test may send a real request, so the command that runs `curl` is
    # replaced.
    run_command = mock_command("qlever.commands.query", "run_command")

    # Arguments for a server on `localhost:7001`, with a query that the
    # predefined query must replace.
    args = MagicMock()
    args.predefined_query = "num-triples"
    args.query = "SELECT * WHERE { ?s ?p ?o } LIMIT 10"
    args.pin_to_cache = False
    args.sparql_endpoint = None
    args.host_name = "localhost"
    args.port = 7001
    args.endpoint_path = ""
    args.accept = "text/tab-separated-values"
    args.show = False

    assert QueryCommand().execute(args)

    curl_cmd = shlex.split(run_command.call_args.args[0])
    assert "query=SELECT (COUNT(*) AS ?count) WHERE { ?s ?p ?o }" in curl_cmd
