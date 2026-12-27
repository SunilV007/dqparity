"""The exceptions dqparity raises, and how any error is put into words without giving data away."""

from __future__ import annotations

import re
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .model import RunResult

_LONGEST_MESSAGE = 500
_CUT = "..."

# Everything from here on is a stack trace, a query plan or a copy of the query.
_TRACE = re.compile(r"JVM stacktrace|Driver stacktrace|\n\s*at |\n== |;\s*\n\s*'?[A-Z][A-Za-z]+[ \[]")
_DRIVER_NOISE = re.compile(r"(?:\[[0-9A-Z]{5}\] )?\[(?:Microsoft|unixODBC)\](?:\[[^\]]*\])*|\s*\(SQL[A-Z][A-Za-z]+\)")
# Spark's account of which task failed, ahead of what went wrong in it.
_STAGE_FAILURE = re.compile(r"Job aborted due to stage failure:.*?\(TID \d+\)(?:\s*\([^)]*\))?:\s*", re.DOTALL)
# Fabric's native engine wraps the reason in a report about itself.
_NATIVE_REASON = re.compile(r"Velox\w*Error\b.*?\bReason:\s*(.*?)(?=\s*Retriable:|\Z)", re.DOTALL)
_JAVA_CLASSES = re.compile(r"^(?:[:\s]*(?:[a-z_]\w*\.)+[A-Z][\w$]*:)*[:\s]*")

_QUOTED = re.compile(r"""(?<![A-Za-z])(['"`]).*?\1""")
# A quote between two letters is an apostrophe, as in "can't", and doesn't start a value.
_OPENING_QUOTE = re.compile(r"""(?<![A-Za-z])['"`]|['"`](?![A-Za-z])""")
# Converting a time zone is about the zone and the date, which the user needs to see.
_ABOUT_A_VALUE = re.compile(
    r"value|conver[ts](?!\w*\s+time ?zone)|(?<![A-Za-z])cast|overflow|truncat|input string"
    r"|could not be parsed|unparseable|malformed"
    r"|invalid literal|invalid input syntax|invalid byte sequence|invalid \w+ character string|xpath syntax error"
    r"|\((?:after|before) year",
    re.IGNORECASE,
)
# MySQL quotes the value and then the name of the key. A cut message has no name left.
_DUPLICATE = re.compile(r"(Duplicate entry ')(?:.*(?=' for key )|.*)", re.DOTALL)
# PostgreSQL and SQL Server list a row's values in brackets after these, without quotes.
_ROW_VALUES = re.compile(r"(\)=\(|Failing row contains \(|duplicate key value is \()(?:.*(?=\))|.*)", re.DOTALL)
# An exception inside the text of a Fabric pipeline failure.
_PIPELINE_CAUSE = re.compile(r"Type=[\w.`+]*Exception,\s*Message=")
# The first group is the engine's error number at the end of a message, which stays.
_NUMBER = re.compile(r"(\(\d{1,5}\)(?=\s*(?:;|$)))|0x[0-9A-Fa-f]+|(?<![A-Za-z_])\d+(?:[.,:-]\d+)*(?:[eE][+-]?\d+)?")


class DQParityError(Exception):
    """Base class of every error dqparity raises on purpose."""


class ConfigError(DQParityError):
    """A settings or check file is wrong."""


class ConnectionFailed(DQParityError):
    """A source or target couldn't be reached or signed in to."""


class LoginFailed(ConnectionFailed):
    """The server refused the sign-in."""


class Unreachable(ConnectionFailed):
    """The server can't be reached from here. Something in its own network may still reach it."""


class CheckFailed(DQParityError):
    """One or more tables didn't pass. `result` holds the whole run."""

    def __init__(self, message: str, result: RunResult | None = None) -> None:
        super().__init__(message)
        self.result = result


def engine_message(error: BaseException) -> str:
    """What the database or Spark said, on one line, without stack traces or driver noise.

    It can quote data, so pass it through `mask_values` before showing, logging or storing it.
    """
    # psycopg's full text adds details, hints and a copy of the query. The first line of the server's answer is enough.
    primary = getattr(getattr(error, "diag", None), "message_primary", None)
    # pyodbc's text is the repr of its arguments, so the message itself is the last one. Spark has none.
    last = error.args[-1] if error.args else None
    text = primary or (last if isinstance(last, str) else str(error))
    text = _TRACE.split(text, maxsplit=1)[0]
    lines = [line for line in text.splitlines() if not line.startswith("An error occurred while calling")]
    text = _STAGE_FAILURE.sub("", _DRIVER_NOISE.sub("", "\n".join(lines)))
    native = _NATIVE_REASON.search(text)
    if native:
        text = native[1]
    text = _JAVA_CLASSES.sub("", " ".join(text.split()))
    if len(text) > _LONGEST_MESSAGE:
        text = text[: _LONGEST_MESSAGE - len(_CUT)] + _CUT
    return text


def pipeline_message(text: str) -> str:
    """The database's own words in the text of a Fabric pipeline failure, or the text itself when it isn't one.

    It can quote data, so pass it through `mask_values` too.
    """
    causes = list(_PIPELINE_CAUSE.finditer(text))
    if not causes:
        return text
    message = text[causes[-1].end() :]  # the innermost one comes last
    end = message.rfind(",Source=")
    return message if end < 0 else message[:end]


def mask_values(text: str) -> str:
    """Take out quoted text and numbers when the message is about a value.

    A message about names, such as an unknown column or a failed login, stays whole.
    """
    text = _ROW_VALUES.sub(r"\1...", _DUPLICATE.sub(r"\1...", text))
    if not _ABOUT_A_VALUE.search(_QUOTED.sub("", text)):
        return text
    opening = _OPENING_QUOTE.search(text)
    if opening:
        start, quote = opening.start(), opening[0]
        # From the first quote to the last, because a value can contain quotes. A message that was cut, or never
        # closes the quote (none follows, or the last one runs into a word), has no safe place to resume.
        rest = text[max(text.rfind(mark) for mark in "'\"`") + 1 :]
        closed = not text.endswith(_CUT) and text.find(quote, start + 1) >= 0 and not rest[:1].isalnum()
        text = f"{text[:start]}'...'{rest if closed else ''}"
    return _NUMBER.sub(lambda found: found[1] or "#", text)


def describe(error: BaseException) -> str:
    """An error for results and logs: our own text as it is, anyone else's with values masked."""
    if isinstance(error, DQParityError):
        return str(error)
    message = mask_values(engine_message(error))
    return f"{type(error).__name__}: {message}" if message else type(error).__name__
