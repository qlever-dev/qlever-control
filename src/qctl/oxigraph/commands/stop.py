from __future__ import annotations

from qctl.base_commands.stop import BaseStopCommand
from qctl.oxigraph.commands.status import StatusCommand


class StopCommand(BaseStopCommand):
    """Stop the Oxigraph server for a given dataset."""

    def default_regex(self) -> str:
        return r"^(\S*/)?oxigraph\s+serve.*%%NAME%%_index"

    def status_command(self) -> StatusCommand:
        return StatusCommand()

    def status_regex(self) -> str:
        # `serve` also matches `serve-read-only`.
        return r"^(\S*/)?oxigraph\s+serve"
