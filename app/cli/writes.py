"""
app/cli/writes.py
─────────────────
What the write commands (`migrations approve | reject`, `dlq resolve`) share.

All three go: read the row (read-only CLI pool) → stop if there is nothing to
send → reviewer name → confirmation → PATCH.  The questions are asked outside
asyncio.run: inside it, the first Ctrl+C only cancels the task and input() keeps
waiting.

Nothing is ever confirmed on the user's behalf: without a terminal (or with
--json) the command needs --yes.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import httpx
import typer

from app.cli.commands import system
from app.cli.output import console, is_tty
from app.cli.util import CliError, fetch_one, http_error, json_object, run_async

REQUEST_TIMEOUT_S = 30.0
CONNECT_TIMEOUT_S = 5.0


def read_row(sql: str, row_id: int) -> dict[str, Any] | None:
    """The one row *sql* selects for *row_id*, or None."""

    async def fetch():
        from app.cli.db import get_cli_conn

        async with get_cli_conn() as conn:
            return await fetch_one(conn, sql, (row_id,))

    return run_async(fetch())


# ── Questions ────────────────────────────────────────────────────────────────


def require_confirmable(yes: bool, json_out: bool) -> None:
    """Refuse a command that would have to ask and cannot."""
    if yes:
        return
    if json_out:
        raise CliError("--json cannot ask for confirmation: add --yes. Nothing was sent.")
    if not is_tty():
        raise CliError(
            "stdin is not a terminal, so nothing can be confirmed: add --yes. Nothing was sent."
        )


def reviewer_name(given: str | None, json_out: bool) -> str:
    """The --reviewer value, asked for on a terminal when it was left out."""
    if given is None:
        if json_out or not is_tty():
            raise CliError(
                "Provide --reviewer / -r: it is only asked for on a terminal, without --json.\n"
                "  Nothing was sent."
            )
        name = ""
        while not name:
            name = _ask("  Reviewer name: ").strip()
        return name
    if not given.strip():
        raise CliError("The reviewer name is empty. Nothing was sent.")
    return given.strip()


def confirm(question: str) -> None:
    """Return on "y" / "yes"; anything else cancels the command (exit 1)."""
    if _ask(f"  {question} [y/N]: ").strip().lower() not in ("y", "yes"):
        _cancel()


def _ask(question: str) -> str:
    # input(), not typer.prompt: click turns Ctrl+C and Ctrl+D into the same Abort.
    try:
        return input(question)
    except EOFError:
        console.print()
        _cancel()


def _cancel():
    console.print("\n  Cancelled\n", style="muted")
    raise typer.Exit(1)


# ── The request ──────────────────────────────────────────────────────────────


@dataclass
class Write:
    """One change sent to the API, and how far it got."""

    check: str  # the command that shows what became of the row
    sent: bool = False

    def unknown(self) -> str:
        return f"The outcome is unknown: check with `{self.check}`."

    def interrupted_message(self) -> str:
        if self.sent:
            return f"Interrupted after the request was sent.\n  {self.unknown()}"
        return "Interrupted; nothing was changed."

    async def patch(self, path: str, body: dict[str, str]) -> dict[str, Any]:
        """PATCH *path* once and return the object of its 200 answer."""
        base = system.API_BASE_URL
        try:
            async with httpx.AsyncClient(
                timeout=httpx.Timeout(REQUEST_TIMEOUT_S, connect=CONNECT_TIMEOUT_S)
            ) as client:
                self.sent = True
                resp = await client.patch(f"{base}{path}", json=body)
        except (httpx.ConnectError, httpx.ConnectTimeout):
            raise CliError(
                f"FastAPI server not reachable at {base.removeprefix('http://')}.\n"
                "  Start with: uvicorn app.main:app --reload\n"
                "  Nothing was changed."
            ) from None
        except httpx.TimeoutException:
            raise CliError(
                f"No answer from the API within {REQUEST_TIMEOUT_S:g}s; it may still be working.\n"
                f"  {self.unknown()}"
            ) from None
        except httpx.HTTPError as exc:
            raise CliError(
                f"The request to the API failed: {str(exc) or exc.__class__.__name__}\n"
                f"  {self.unknown()}"
            ) from None

        if resp.status_code != 200:
            message = http_error(resp)
            # 503 is an answer the API chose; its detail says what happened.
            if resp.status_code >= 500 and resp.status_code != 503:
                message += f"\n  {self.unknown()}"
            raise CliError(message)
        result = json_object(resp)
        if "id" not in result:
            raise CliError(f"Unexpected response from the API.\n  {self.unknown()}")
        return result
