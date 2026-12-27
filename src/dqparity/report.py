"""Turns a run into a text summary and an HTML one."""

from __future__ import annotations

import sys
import textwrap
import unicodedata
from collections.abc import Iterable
from datetime import UTC
from html import escape

from .model import METRICS, Mismatch, NotChecked, RunResult, Status, TableResult

_WIDTH = 110
_SHOWN = 5
# With more tables than this, a passing table gets one line only.
_MOST_DETAILED = 20
# Control characters, lone surrogates, and line and paragraph separators.
_UNPRINTABLE = ("Cc", "Cs", "Zl", "Zp")
_COLOURS = {Status.PASS: "#2e9e44", Status.WARN: "#c98a00", Status.ERROR: "#d9534f", Status.FAIL: "#d9534f"}
_BORDER = "border-bottom:1px solid currentColor"
_CELL = f"text-align:left;vertical-align:top;padding:4px 10px;background:transparent;{_BORDER}"


def to_text(run: RunResult) -> str:
    """The summary as text, failed tables first."""
    lines = [one_line(_header(run))]
    compact = len(run.tables) > _MOST_DETAILED
    brief: list[str] = []
    names, step = steps(run), 0
    for table in _failed_first(run):
        if names and table.step != step:
            if brief:
                lines += ["", *brief]
                brief = []
            step = table.step
            lines += ["", names[step]]
        if compact and table.status is Status.PASS:
            brief.append(table_line(table))
        else:
            lines += ["", *_table_lines(table, run.saved_to)]
    if brief:
        lines += ["", *brief]
    for text in (metrics_text(run), rows_skipped_text(run)):
        if text:
            lines += ["", *_wrap(text, "")]
    if run.not_checked:
        lines += ["", "Not checked:"]
        for item in run.not_checked:
            lines += _wrap(not_checked_text(item), "  ")
    if run.saved_to:
        lines.append("")
        lines.extend(_wrap(_saved_text(run.saved_to), ""))
    return "\n".join(lines)


def _saved_text(prefix: str) -> str:
    """Names the results tables. `prefix` is what their names start with, such as "dq.dqparity_"."""
    rest = "_" if prefix.endswith("_") else prefix
    return f"Results saved to {prefix}runs, {rest}checks, {rest}measures and {rest}mismatches"


def _more(count: int, saved_to: str | None) -> str:
    """Says how many differences aren't listed, and where to find them."""
    where = f" in {saved_to}mismatches" if saved_to else ""
    return f"and {count:,} more{where}"


def table_line(table: TableResult) -> str:
    """One line saying how a table did."""
    again = " (checked again)" if table.rechecked else ""
    seconds = (table.finished_at - table.started_at).total_seconds()
    parts = [f"{table.status.value.upper():<5}", table.name, _row_count(table), f"{seconds:.1f} s{again}"]
    return one_line("  ".join(part for part in parts if part))


def _row_count(table: TableResult) -> str:
    """The source's row count, when a row_count check read it."""
    counts = (m.source_value for c in table.checks if c.check == "row_count" for m in c.measures)
    count = next(counts, None) or rows_ruled(table)
    return _count(int(count), "row") if count else ""


def rows_ruled(table: TableResult) -> str | None:
    """How many rows the rules looked at, in a table that isn't compared with anything."""
    if table.compared:
        return None
    return next((m.target_value for c in table.checks if c.check == "rules" for m in c.measures), None)


def not_checked_text(item: NotChecked) -> str:
    where = " (Fabric)" if item.side == "target" else ""
    return f"{item.table}{where}: {item.reason}"


def metrics_text(run: RunResult) -> str | None:
    """What was chosen and what wasn't, when that is the same in every table and isn't everything."""
    chosen = {table.metrics for table in run.tables if table.compared}
    if len(chosen) != 1 or chosen == {tuple(METRICS)}:
        return None
    (metrics,) = chosen
    left = [name for name in METRICS if name not in metrics]
    return f"Metrics validated: {', '.join(metrics)}. Not validated: {', '.join(left)}."


def rows_skipped_text(run: RunResult) -> str | None:
    """One sentence that names the tables whose rows weren't compared."""
    names = [table.name for table in run.tables if table.rows_skipped]
    if not names:
        return None
    listed = ", ".join(names[:20]) + (f" and {len(names) - 20} more" if len(names) > 20 else "")
    return f"Rows weren't compared one by one in {_count(len(names), 'table')}: {listed}."


def one_line(text: str) -> str:
    """The text with line breaks and other control characters escaped, so that it stays on one line."""
    return "".join(
        c.encode("unicode_escape").decode("ascii") if unicodedata.category(c) in _UNPRINTABLE else c for c in text
    )


def safe_print(text: str) -> None:
    """Print, escaping the characters that the output can't encode."""
    try:
        print(text, flush=True)
    except UnicodeEncodeError:
        encoding = sys.stdout.encoding
        print(text.encode(encoding, "backslashreplace").decode(encoding), flush=True)


def _header(run: RunResult) -> str:
    failed = sum(table.status in (Status.FAIL, Status.ERROR) for table in run.tables)
    warned = sum(table.status is Status.WARN for table in run.tables)
    started = run.started_at.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S")
    warnings = f", {warned} with warnings" if warned else ""
    tables = _count(len(run.tables), "table")
    forgotten = sum(item.side == "source" and not item.expected for item in run.not_checked)
    unchecked = f", {forgotten} not checked" if forgotten else ""
    return f"dqparity {run.package_version} | {started} UTC | {tables}, {failed} failed{warnings}{unchecked}"


def _failed_first(run: RunResult) -> list[TableResult]:
    """Step by step from the source on, and in each step the failed tables first."""
    order = list(Status)
    return sorted(run.tables, key=lambda table: (table.step, -order.index(table.status)))


def steps(run: RunResult) -> dict[int, str]:
    """What each step is called. Empty when the run has only one."""
    found = sorted({table.step for table in run.tables})
    if len(found) < 2:
        return {}
    names = {}
    for step in found:
        tables = [table for table in run.tables if table.step == step]
        schemas = dict.fromkeys(table.target.split(": ")[-1].rpartition(".")[0].split(".")[-1] for table in tables)
        kinds = {
            ("transformed" if table.transformed else "loaded from the source") if table.compared else "with rules"
            for table in tables
        }
        where = ", ".join(name for name in schemas if name)
        names[step] = f"Step {step}: {' and '.join(sorted(kinds))}" + (f" ({where})" if where else "")
    return names


def upstream_text(table: TableResult) -> str:
    """That the error may lie in a table this one is made from."""
    if not table.broken_inputs:
        return ""
    names = ", ".join(table.broken_inputs)
    return f"It is made from {names}, which didn't pass: look there first"


def _count(number: int, noun: str) -> str:
    return f"{number:,} {noun}{'' if number == 1 else 's'}"


def _wrap(text: str, indent: str, hanging: str = "  ") -> list[str]:
    lines: list[str] = []
    for number, part in enumerate(text.splitlines() or [""]):
        first = indent if number == 0 else indent + hanging
        lines += textwrap.wrap(
            one_line(part), _WIDTH, initial_indent=first, subsequent_indent=indent + hanging, break_on_hyphens=False
        )
    return lines


def _table_lines(table: TableResult, saved_to: str | None) -> list[str]:
    lines = [table_line(table)]
    lines += _wrap(f"{table.source} -> {table.target}" if table.compared else f"rules on {table.target}", "  ")
    if table.broken_inputs:
        lines += _wrap(upstream_text(table), "  ")
    if table.cutoff:
        lines += _wrap(f"cut-off: {table.cutoff}", "  ")
    for check in table.checks:
        lines += _wrap(f"{check.check:<10}  {check.status.value:<5}  {check.message}", "  ", " " * 19)
    if table.mismatches:
        lines.append(f"  {_rows_title(table)}:")
        for mismatch in table.mismatches[:_SHOWN]:
            lines += _wrap(_mismatch_text(mismatch), "    ")
        if len(table.mismatches) > _SHOWN:
            lines += _wrap(_more(len(table.mismatches) - _SHOWN, saved_to), "    ")
    if table.not_compared:
        lines += _wrap(f"not compared: {_not_compared_text(table)}", "  ")
    return lines


def _rows_title(table: TableResult) -> str:
    ruled = [mismatch.kind == "breaks_rule" for mismatch in table.mismatches]
    if all(ruled):
        return "rows that break a rule"
    return "rows that differ or break a rule" if any(ruled) else "rows that differ"


def _mismatch_text(mismatch: Mismatch) -> str:
    keys = ", ".join(f"{name}={_value(value)}" for name, value in mismatch.keys.items())
    if mismatch.kind == "breaks_rule":
        value = f" ({mismatch.column} is {_value(mismatch.target_value)})" if mismatch.column else ""
        return f"{keys}  breaks: {mismatch.reason}{value}"
    kind = "changed" if mismatch.kind == "different" else mismatch.kind.replace("_", " ")
    text = f"{kind}  {keys}"
    if mismatch.column is not None:
        text += f"  {mismatch.column}: {mismatch.reason or 'differs'}"
    elif mismatch.reason:
        text += f"  {mismatch.reason}"
    # Masked values are often described alike ("number" and "number"), which tells the reader nothing.
    if mismatch.source_value != mismatch.target_value:
        text += f" (source {_value(mismatch.source_value)}; target {_value(mismatch.target_value)})"
    return text


def _value(value: str | None) -> str:
    # Escaped here so that a line break inside a value doesn't look like a new line of the report.
    return "NULL" if value is None else one_line(value)


def _not_compared_text(table: TableResult) -> str:
    return "; ".join(f"{column} ({reason})" for column, reason in table.not_compared)


def to_html(run: RunResult) -> str:
    """The summary as self-contained HTML that reads well on light and dark themes."""
    head = "".join(f"<th style='{_CELL}'>{title}</th>" for title in ("Status", "Table", "Details"))
    body = "".join(_table_row(table, run.saved_to) for table in _failed_first(run))
    saved = f"<p>{escape(_saved_text(run.saved_to))}</p>" if run.saved_to else ""
    for text in (metrics_text(run), rows_skipped_text(run)):
        if text:
            saved += f"<p>{escape(one_line(text))}</p>"
    if run.not_checked:
        items = _list(escape(one_line(not_checked_text(item))) for item in run.not_checked)
        saved += f"<p>Not checked</p>{items}"
    return (
        "<div style='color:currentColor;background:transparent'>"
        f"<p><strong>{escape(_header(run))}</strong></p>"
        "<table style='border-collapse:collapse;background:transparent'>"
        f"<tr>{head}</tr>{body}</table>{saved}</div>"
    )


def _status(status: Status) -> str:
    return f"<strong style='color:{_COLOURS[status]}'>{status.value.upper()}</strong>"


def _table_row(table: TableResult, saved_to: str | None) -> str:
    again = "<br><small>checked again</small>" if table.rechecked else ""
    about = f"{escape(table.source)} &rarr; {escape(table.target)}" if table.compared else "rules"
    name = f"{escape(table.name)}<br><small>{about}</small>"
    cells = (_status(table.status) + again, name, _details(table, saved_to))
    return "<tr>" + "".join(f"<td style='{_CELL}'>{cell}</td>" for cell in cells) + "</tr>"


def _details(table: TableResult, saved_to: str | None) -> str:
    summary = _count(len(table.checks), "check")
    if table.mismatches:
        summary += f", {_count(len(table.mismatches), 'listed difference')}"
    parts = [f"<p>{escape(upstream_text(table))}.</p>"] if table.broken_inputs else []
    parts += [f"<p>cut-off: {escape(table.cutoff)}</p>"] if table.cutoff else []
    parts.append(
        _list(f"{_status(check.status)} {escape(check.check)}: {escape(check.message)}" for check in table.checks)
    )
    if table.mismatches:
        shown = [escape(_mismatch_text(mismatch)) for mismatch in table.mismatches[:_SHOWN]]
        if len(table.mismatches) > _SHOWN:
            shown.append(escape(_more(len(table.mismatches) - _SHOWN, saved_to)))
        parts.append(f"<p>{_rows_title(table).capitalize()}</p>{_list(shown)}")
    if table.not_compared:
        parts.append(f"<p>Not compared: {escape(_not_compared_text(table))}</p>")
    opened = "" if table.status is Status.PASS else " open"
    return f"<details{opened}><summary>{summary}</summary>{''.join(parts)}</details>"


def _list(items: Iterable[str]) -> str:
    return "<ul>" + "".join(f"<li>{item}</li>" for item in items) + "</ul>"
