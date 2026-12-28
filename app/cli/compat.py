"""
app/cli/compat.py
─────────────────
What typer 0.16 gets wrong with click >= 8.3:

  • click no longer counts typer's ``default=None`` as missing, so a command ran
    with None for a required argument;
  • click's Argument now takes ``help`` and overwrites the one typer stored, so
    ``--help`` listed arguments without a description;
  • ``--help`` printed "[default: None]" for every optional value;
  • a group without a command (``driftengine jobs``) printed an empty "Error" box
    under its help.

Delete this once typer is upgraded (or click pinned below 8.3).
"""
import click
import typer
from typer import rich_utils
from typer.core import TyperArgument, TyperCommand

_argument_init = TyperArgument.__init__
_format_error = rich_utils.rich_format_error
# Raised by click >= 8.2 once the help has been printed; absent before that.
_NO_ARGS = getattr(click.exceptions, "NoArgsIsHelpError", ())


def _init_keeping_help(self, *args, **kwargs):
    _argument_init(self, *args, **kwargs)
    self.help = kwargs.get("help")


def _format_error_unless_help(error: click.ClickException) -> None:
    if not isinstance(error, _NO_ARGS):
        _format_error(error)


class _Command(TyperCommand):
    """Enforces required arguments and tidies ``--help``."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        for param in self.params:
            if param.default is None:
                param.show_default = False

    def parse_args(self, ctx: click.Context, args: list[str]) -> list[str]:
        rest = super().parse_args(ctx, args)
        if not ctx.resilient_parsing:
            for param in self.params:
                if param.required and ctx.params.get(param.name) is None:
                    raise click.MissingParameter(ctx=ctx, param=param)
        return rest


def apply(*groups: typer.Typer) -> None:
    """Fix every command of *groups*; call before the click commands are built."""
    TyperArgument.__init__ = _init_keeping_help
    rich_utils.rich_format_error = _format_error_unless_help
    for group in groups:
        for command in group.registered_commands:
            command.cls = _Command
