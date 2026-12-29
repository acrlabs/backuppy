import logging
from io import StringIO

import pytest

from backuppy.args import parse_args
from backuppy.run import setup_logging


@pytest.mark.parametrize(
    "tty, options, colored",
    [(True, [], True), (False, [], False), (True, ["--nocolor"], False)],
)
def test_log_color(monkeypatch, tty, options, colored):
    stream = StringIO()
    monkeypatch.setattr(stream, "isatty", lambda: tty)
    monkeypatch.setattr("sys.stderr", stream)
    monkeypatch.delenv("NO_COLOR", raising=False)
    root = logging.getLogger()
    monkeypatch.setattr(root, "handlers", [])
    monkeypatch.setattr(root, "level", root.level)
    args = parse_args("test", [*options, "list", "--name", "example"])
    setup_logging(nocolor=args.nocolor)
    root.warning("test message")
    assert "test message" in stream.getvalue()
    assert ("\x1b[" in stream.getvalue()) == colored
