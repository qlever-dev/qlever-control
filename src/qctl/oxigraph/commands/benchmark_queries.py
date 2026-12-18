from __future__ import annotations

from qctl.base_commands.benchmark_queries import BaseBenchmarkQueriesCommand
from qctl.oxigraph.commands.index_stats import IndexStatsCommand


class BenchmarkQueriesCommand(BaseBenchmarkQueriesCommand):
    """Run benchmark queries against the Oxigraph SPARQL endpoint."""

    def index_stats_command(self) -> IndexStatsCommand:
        return IndexStatsCommand()
