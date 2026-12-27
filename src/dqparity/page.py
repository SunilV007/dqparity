"""The report page: one HTML file that shows a whole run."""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from datetime import UTC
from decimal import Decimal, InvalidOperation
from html import escape
from pathlib import Path

from . import platforms, report
from .checks import BOTH_EMPTY, NO_SUCH_COLUMN
from .errors import ConfigError
from .model import METRICS, TOTALS, CheckResult, Measure, RunResult, Status, TableResult

_SHOWN_ROWS = 100
_SHOWN_COLUMNS = 300
_BROKEN = (Status.FAIL, Status.ERROR)
_CHECKS = {
    "schema": "columns and their types",
    "row_count": "number of rows",
    "duplicates": "repeated rows",
    "totals": "totals of the columns",
    "rows": "every row, by hash",
    "history": "the periods of a history table",
    "rules": "the rules given for a table",
}
# Words that depend on the run. Data can't hold these marks: they are not characters of any text.
_HERE, _ROWS_GIVEN, _GIVEN, _GIVEN_COLUMN, _GIVEN_ROWS = (chr(0x10FFF9 + number) for number in range(5))
_METRICS = {
    "schema": f"Every {_GIVEN_COLUMN} is in {_HERE}, with a type that can hold its values",
    "row_count": "Both sides have the same number of rows",
    "duplicates": f"No key or row repeats more often in {_HERE} than in the {_GIVEN_ROWS}",
    "nulls": "Each column has the same number of NULLs",
    "sum": "Each number column adds up to the same",
    "min": "Each number and date column has the same smallest value",
    "max": "Each number and date column has the same largest value",
    "text_length": "Each text column has the same total length",
    "rows": "Every row is the same, compared by hash",
}
_MEASURED = {"text_length": "length"}  # the name that the totals check stores
_HIDDEN = ("number", "date", "date and time", "time", "true or false")  # what stands for a value that isn't shown
_WORDS = {Status.PASS: "Passed", Status.WARN: "Warning", Status.FAIL: "Failed", Status.ERROR: "Error"}
_KINDS = {
    "missing_in_target": f"Missing in {_HERE}",
    "extra_in_target": f"Only in {_HERE}",
    "duplicate_in_target": f"Repeated in {_HERE}",
    "different": "Changed",
    "breaks_rule": "Breaks a rule",
}
_COLUMNS = ("Status", "Table", _ROWS_GIVEN, f"Rows in {_HERE}", "Difference", "What was found")

# An equals sign whose lower line becomes a check mark. docs/logo has the same drawing as a file.
_LOGO = (
    "<svg class='logo' width='32' height='32' viewBox='0 0 48 48' aria-hidden='true'>"
    "<rect width='48' height='48' rx='11' fill='#0f4c5c'/>"
    "<g fill='none' stroke-width='5' stroke-linecap='round' stroke-linejoin='round'>"
    "<path d='M12 19H27' stroke='#fff'/><path d='M12 29.5H19L24.5 35.5L37 17' stroke='#7fe0c3'/></g></svg>"
)

_LIGHT = """--bg:#f4f6f6;--panel:#fff;--fg:#13262f;--soft:#52636b;--line:#d8dfe1;--shade:#eef2f3;--link:#0f4c5c;
--pass:#1a7340;--warn:#875300;--fail:#b3261e;--error:#6a4594;
--pass-bg:#e2f3e8;--warn-bg:#fdefd3;--fail-bg:#fbe4e1;--error-bg:#eee6f7"""
_STYLE = """
:root{color-scheme:light dark;LIGHT}
@media (prefers-color-scheme:dark){:root{--bg:#0f181c;--panel:#17242a;--fg:#e6edef;--soft:#9fb0b7;--line:#2b3b42;
--shade:#1e2e35;--link:#7fe0c3;--pass:#6fd393;--warn:#eebb5c;--fail:#ff9d92;--error:#cbaef0;
--pass-bg:#17382a;--warn-bg:#3b2f16;--fail-bg:#46231f;--error-bg:#33274a}}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--fg);font:15px/1.5 system-ui,-apple-system,"Segoe UI",sans-serif;
overflow-wrap:anywhere}
.page{max-width:1240px;margin:0 auto;padding:24px 20px 48px}
.brand{display:flex;align-items:center;gap:10px;font-size:1.15rem;font-weight:600;margin-bottom:24px}
.brand .soft{font-weight:400;font-size:.95rem;margin-left:auto}
.logo{flex:none}
h1{font-size:1.9rem;line-height:1.2;margin:0 0 6px}
h2{font-size:1.25rem;margin:40px 0 4px}
h3{font-size:1rem;margin:24px 0 8px}
h3.step{margin:0;padding:24px 16px 8px}
p{margin:0 0 8px}
.soft{color:var(--soft)}
.outcome{font-size:1.15rem;margin:0 0 20px}
.panel{background:var(--panel);border:1px solid var(--line);border-radius:10px}
.top{padding:24px}
.bar{display:flex;gap:3px;height:14px;margin-bottom:12px}
.bar span{border-radius:3px;min-width:6px}
.bar .pass{background:var(--pass)}.bar .warn{background:var(--warn)}
.bar .fail{background:var(--fail)}.bar .error{background:var(--error)}
.legend{display:flex;flex-wrap:wrap;gap:8px 24px;margin:0;padding:0;list-style:none}
.legend li::before{content:"";display:inline-block;width:11px;height:11px;border-radius:3px;margin-right:8px;
background:var(--line)}
.legend .pass::before{background:var(--pass)}.legend .warn::before{background:var(--warn)}
.legend .fail::before{background:var(--fail)}.legend .error::before{background:var(--error)}
.legend b{font-size:1.3rem;margin-right:4px;font-variant-numeric:tabular-nums}
.facts{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:16px 24px;margin:24px 0 0;
padding-top:20px;border-top:1px solid var(--line)}
.facts dt{color:var(--soft);font-size:.87rem}
.facts dd{margin:0;font-weight:600;font-variant-numeric:tabular-nums}
.status{display:inline-block;font-weight:600;font-size:.87rem;line-height:1.6;padding:0 8px;border-radius:5px;
white-space:nowrap}
.status.pass{color:var(--pass);background:var(--pass-bg)}.status.warn{color:var(--warn);background:var(--warn-bg)}
.status.fail{color:var(--fail);background:var(--fail-bg)}.status.error{color:var(--error);background:var(--error-bg)}
.tables{margin-top:12px;overflow:hidden}
.row{display:grid;grid-template-columns:86px 2.1fr .9fr .9fr .8fr 3fr 16px;gap:16px;padding:12px 16px;
align-items:start}
.head{color:var(--soft);font-size:.87rem;background:var(--shade);border-bottom:1px solid var(--line)}
.tables>details{border-bottom:1px solid var(--line)}
.tables>details:last-child{border-bottom:0}
summary{cursor:pointer}
.row{list-style:none}
.row::-webkit-details-marker{display:none}
.row:not(.head):hover{background:var(--shade)}
summary:focus-visible,select:focus-visible,input:focus-visible{outline:2px solid var(--link);outline-offset:-2px}
.row:not(.head)>span:last-child::before{content:"";display:block;width:8px;height:8px;margin:6px 0 0 2px;
border:solid var(--soft);border-width:0 2px 2px 0;transform:rotate(-45deg)}
details[open]>.row>span:last-child::before{transform:rotate(45deg)}
.name b{display:block}
.name span{color:var(--soft);font-size:.87rem}
.number{text-align:right;font-variant-numeric:tabular-nums}
.inside{padding:0 16px 24px 118px}
.inside .facts{margin-top:4px;padding-top:16px}
.scroll{overflow-x:auto}
table{border-collapse:collapse;width:100%}
th,td{text-align:left;vertical-align:top;padding:7px 16px 7px 0;border-bottom:1px solid var(--line);
overflow-wrap:break-word}
th{color:var(--soft);font-weight:400;font-size:.87rem}
tr:last-child td{border-bottom:0}
td:first-child,th:first-child{min-width:7em}
td.number,th.number{text-align:right;white-space:nowrap}
.panel>.scroll{padding:4px 20px 8px}
.differs{color:var(--fail);font-weight:600}
code{font:.92em ui-monospace,Consolas,monospace}
.more{margin-top:16px}
.more>summary{color:var(--link);font-weight:600}
.about{margin:0 0 4px;color:var(--soft)}
.label{display:none}
.filter{display:flex;flex-wrap:wrap;gap:12px;margin:12px 0 0}
.filter[hidden]{display:none}
select,input{font:inherit;color:inherit;background:var(--panel);border:1px solid var(--line);border-radius:6px;
padding:5px 10px}
ul{margin:4px 0;padding-left:20px}
footer{margin-top:40px;color:var(--soft);font-size:.87rem}
@media (max-width:820px){
.page{padding:16px 12px 32px}.top{padding:16px}
.head{display:none}
.row{grid-template-columns:1fr 1fr 1fr;gap:6px 12px;position:relative}
.row>span:nth-child(-n+2),.row>span:nth-child(6){grid-column:1/-1}
.row>span:last-child{position:absolute;right:16px;top:14px}
.row .number{text-align:left}
.label{display:block;color:var(--soft);font-size:.87rem}
.inside{padding:0 16px 20px}
.metrics td:nth-child(2),.metrics th:nth-child(2){display:none}
.facts{grid-template-columns:1fr 1fr}
}
@media print{:root{LIGHT;--bg:#fff}
.page{max-width:none;padding:0}.filter,.row>span:last-child{display:none}
*{print-color-adjust:exact;-webkit-print-color-adjust:exact}
details::details-content{content-visibility:visible;height:auto}
.row,tr{break-inside:avoid}}
""".replace("LIGHT", _LIGHT)

# The only script: it filters the tables by status and name. The boxes stay hidden where scripts don't run.
_SCRIPT = """
var box=document.getElementById("filter"),pick=box.querySelector("select"),find=box.querySelector("input");
box.hidden=false;
function show(){var words=find.value.toLowerCase();
document.querySelectorAll("details[data-status]").forEach(function(item){
item.hidden=(pick.value!==""&&item.getAttribute("data-status")!==pick.value)||
item.querySelector(".name").textContent.toLowerCase().indexOf(words)<0;});}
pick.addEventListener("change",show);find.addEventListener("input",show);
"""


def prepare(path: str | Path) -> Path:
    """Check that the path can hold a page and create its folder."""
    found = platforms.local_path(path)
    if found.suffix.lower() not in (".html", ".htm"):
        raise ConfigError(f"The report {found.name} must be an HTML file. Use a name that ends in .html.")
    try:
        found.parent.mkdir(parents=True, exist_ok=True)
    except OSError as error:
        raise ConfigError(f"The folder of the report {found.name} can't be created: {error.strerror}.") from None
    return found


def save(run: RunResult, path: str | Path) -> None:
    """Write the run as one HTML page, replacing what was there."""
    found = prepare(path)
    found.write_text(to_page(run), encoding="utf-8", errors="backslashreplace", newline="\n")


def _text(value: object) -> str:
    return escape(report.one_line(str(value)))


def _connections(run: RunResult) -> list[str]:
    loaded = (table.source for table in run.tables if table.compared)
    return list(dict.fromkeys(source.split(": ", 1)[0] for source in loaded if ": " in source))


def _title(run: RunResult) -> str:
    if run.tables and not any(table.compared for table in run.tables):
        return f"Rules in {_HERE}"
    if run.tables and all(table.transformed or not table.compared for table in run.tables):
        return f"Transformations in {_HERE}"
    if any(table.transformed for table in run.tables):
        return f"Load and transformations in {_HERE}"
    sources = _connections(run)
    return f"{', '.join(sources) or 'Source'} to {_HERE}"


def _outcome(run: RunResult) -> str:
    counts = {status: sum(table.status is status for table in run.tables) for status in Status}
    forgotten = sum(item.side == "source" and not item.expected for item in run.not_checked)
    total = len(run.tables) + forgotten
    matching = counts[Status.PASS]
    ruled = _is_ruled(run)
    good = "passed" if ruled else f"match{'es' if matching == 1 else ''}"
    first = f"{matching} of {total} table{'' if total == 1 else 's'} {good}."
    parts = [
        (counts[Status.FAIL], *(("failed", "failed") if ruled else ("differs", "differ"))),
        (counts[Status.ERROR], "couldn't be checked", "couldn't be checked"),
        (counts[Status.WARN], "has a warning", "have a warning"),
        (forgotten, "wasn't checked", "weren't checked"),
    ]
    rest = [f"{count} {one if count == 1 else many}" for count, one, many in parts if count]
    return f"{first} {', '.join(rest)}." if rest else first


def _is_ruled(run: RunResult) -> bool:
    """Whether any table has rules: then a table can fail without differing from anything."""
    return any(check.check in ("rules", "history") for table in run.tables for check in table.checks)


def _duration(seconds: float) -> str:
    if seconds < 60:
        return f"{seconds:.0f} s"
    minutes, seconds = divmod(round(seconds), 60)
    return f"{minutes} min {seconds} s"


def _number(value: str | None, sign: bool = False) -> str:
    if value is None:
        return "-"
    try:
        number = Decimal(value)
    except InvalidOperation:
        return value
    return f"{number:+,}" if sign and number else f"{number:,}"


def _rows_counted(table: TableResult) -> tuple[str, str, str]:
    """Rows in the source, in Fabric and the difference; dashes when they weren't counted."""
    for check in table.checks:
        if check.check != "row_count":
            continue
        for measure in check.measures:
            source, target = measure.source_value, measure.target_value
            if source is not None and target is not None:
                difference = str(int(target) - int(source))
                return _number(source), _number(target), _number(difference, sign=True)
    return "-", _number(report.rows_ruled(table)), "-"


def _reason(table: TableResult) -> str:
    """Why the table has its status, and whether to look at another one first."""
    parts = [_own_reason(table), report.upstream_text(table)]
    if parts[1] and not parts[0]:
        parts[0] = "Everything matches"
    return ". ".join(part for part in parts if part)


def _own_reason(table: TableResult) -> str:
    """One sentence on why the table has its status."""
    if table.status is Status.PASS:
        explained = next((check.message for check in table.checks if check.message.startswith("explained")), "")
        ruled = "" if table.compared else ". ".join(check.message for check in table.checks)
        return ruled or explained.capitalize()
    order = ["rows", "row_count", "duplicates", "totals", "history", "rules", "schema", "setup"]
    worst = [check for check in table.checks if check.status is table.status]
    worst.sort(key=lambda check: order.index(check.check) if check.check in order else len(order))
    return report.one_line(worst[0].message) if worst else ""


def _status(status: Status) -> str:
    return f"<span class='status {status.value}'>{_WORDS[status]}</span>"


def _table(head: Sequence[str], rows: Iterable[Sequence[str]], numbers: Sequence[int] = ()) -> str:
    """A table whose cells are HTML already."""

    def cells(tag: str, values: Sequence[str]) -> str:
        return "".join(
            f"<{tag}{' class=number' if index in numbers else ''}>{value}</{tag}>" for index, value in enumerate(values)
        )

    body = "".join(f"<tr>{cells('td', row)}</tr>" for row in rows)
    return f"<div class='scroll'><table><thead><tr>{cells('th', head)}</tr></thead><tbody>{body}</tbody></table></div>"


def _metric_status(table: TableResult, metric: str) -> Status | None:
    """How a table did on one metric. None when it wasn't chosen, or when no column has it."""
    if metric not in table.metrics:
        return None
    kind = METRICS[metric]
    check = next((check for check in table.checks if check.check == kind), None)
    if check is None:
        return Status.ERROR  # something went wrong before its turn
    if kind != "totals" or not check.measures or check.message == BOTH_EMPTY:
        return None if check.message == NO_SUCH_COLUMN else check.status
    name = _MEASURED.get(metric, metric)
    found = [measure.status for measure in check.measures if measure.metric in (name, "column")]
    return Status.worst(found) if found else None


def _metrics(run: RunResult) -> str:
    """How many tables did how on each metric."""
    order = (Status.PASS, Status.WARN, Status.FAIL, Status.ERROR)
    rows = []
    for metric, about in _METRICS.items():
        found = [_metric_status(table, metric) for table in run.tables]
        chosen = any(metric in table.metrics for table in run.tables)
        counts = [found.count(status) for status in order]
        cells = [f"{count:,}" if count else "<span class='soft'>-</span>" for count in counts]
        if chosen and any(counts):
            result = _status(Status.worst(status for status in found if status is not None))
        else:
            result = f"<span class='soft'>{'No such column' if chosen else 'Not chosen'}</span>"
        rows.append((f"<code>{metric}</code>", _text(about), result, *cells))
    head = ("Metric", "What it checks", "Result", *(_WORDS[status] for status in order))
    return f"<div class='panel metrics'>{_table(head, rows, numbers=(3, 4, 5, 6))}</div>"


def _checks_table(table: TableResult) -> str:
    rows = [
        (
            f"<code>{_text(check.check)}</code>",
            _status(check.status),
            _text(check.message),
            f"{check.seconds:.1f} s" if check.seconds else "",
        )
        for check in table.checks
    ]
    return _table(("Check", "Result", "What was found", "Time"), rows, numbers=(3,))


def _schema_problems(check: CheckResult) -> str:
    wrong = [measure for measure in check.measures if measure.status is not Status.PASS]
    if check.check != "schema" or not wrong:
        return ""
    rows = []
    for m in wrong:
        # The message starts with the column, which has a cell of its own.
        said = (m.message or m.metric).removeprefix(f"{m.column}: ").removeprefix(f"{m.column} ")
        cells = (m.column or "", m.source_value or "-", m.target_value or "-", said[:1].upper() + said[1:])
        rows.append((_status(m.status), *map(_text, cells)))
    return "<h3>Columns with a problem</h3>" + _table(("Result", "Column", _GIVEN, _HERE, "Problem"), rows)


def _total(measure: Measure | None) -> str:
    """One total of one column: a single value where both sides agree."""
    if measure is None:
        return ""
    source, target = measure.source_value, measure.target_value
    if source == target and not measure.difference:
        return "same" if source in _HIDDEN else _text(_number(source))
    if source in _HIDDEN and target in _HIDDEN:
        text = f"differs by {_text(_number(measure.difference))}" if measure.difference else "differs"
    else:
        text = f"{_text(_number(source))} &rarr; {_text(_number(target))}"
    return text if measure.status is Status.PASS else f"<span class='differs'>{text}</span>"


def _totals(check: CheckResult) -> str:
    """Every column's totals, those that differ first."""
    columns: dict[str, dict[str, Measure]] = {}
    for measure in check.measures:
        if measure.column is not None:
            columns.setdefault(measure.column, {})[measure.metric] = measure
    if check.check != "totals" or not columns:
        return ""
    names = [_MEASURED.get(name, name) for name in TOTALS]
    used = [name for name in names if any(name in found for found in columns.values())]

    def status(name: str) -> Status:
        return Status.worst(measure.status for measure in columns[name].values())

    wrong = [name for name in columns if status(name) is not Status.PASS]
    fine = [name for name in columns if status(name) is Status.PASS]
    said = {"nulls": "NULLs", "sum": "Sum", "min": "Smallest", "max": "Largest", "length": "Text length"}
    head = ("Column", "Result", *(said[name] for name in used))

    def rows(chosen: Sequence[str]) -> str:
        lines = []
        for name in chosen[:_SHOWN_COLUMNS]:
            broken = columns[name].get("column")
            cells = [_total(columns[name].get(metric)) for metric in used]
            if broken is not None and cells:
                cells[0] = _text(broken.message or "")
            lines.append((_text(name), _status(status(name)), *cells))
        more = len(chosen) - _SHOWN_COLUMNS
        rest = f"<p class='about'>and {more:,} more columns</p>" if more > 0 else ""
        return _table(head, lines, numbers=range(2, len(head))) + rest

    parts = []
    if wrong:
        parts.append(f"<h3>Column totals that differ</h3><p class='about'>{_GIVEN} &rarr; {_HERE}</p>{rows(wrong)}")
    if fine:
        count = f"{len(fine):,} column{'' if len(fine) == 1 else 's'}"
        parts.append(f"<details class='more'><summary>Totals that match, {count}</summary>{rows(fine)}</details>")
    return "".join(parts)


def _rules(check: CheckResult) -> str:
    """Every rule, those that are broken first."""
    if check.check not in ("rules", "history") or len(check.measures) < 2:
        return ""
    order = list(Status)
    ruled = sorted(check.measures[1:], key=lambda measure: -order.index(measure.status))
    rows = [
        (_status(m.status), _text(m.message or ""), "-" if m.target_value is None else _text(_number(m.target_value)))
        for m in ruled
    ]
    title = "Rules" if check.check == "rules" else "Versions and their periods"
    return f"<h3>{title}</h3>" + _table(("Result", "Rule", "Rows that break it"), rows, numbers=(2,))


def _differing_rows(table: TableResult, saved_to: str | None) -> str:
    if not table.mismatches:
        return ""
    rows = []
    for item in table.mismatches[:_SHOWN_ROWS]:
        keys = ", ".join(f"{name} = {report._value(value)}" for name, value in item.keys.items())
        source, target = item.source_value, item.target_value
        # Masked values are often described alike, which tells the reader nothing.
        shown = item.column is not None and source != target
        ruled = item.kind == "breaks_rule"
        rows.append(
            (
                _KINDS[item.kind],
                _text(keys),
                _text(item.column or ""),
                _text(report._value(source)) if shown and not ruled else "",
                _text(report._value(target)) if shown or (ruled and item.column) else "",
                _text(item.reason or ("differs" if item.column else "")),
            )
        )
    more = len(table.mismatches) - _SHOWN_ROWS
    rest = f"<p class='about'>{_text(report._more(more, saved_to))}</p>" if more > 0 else ""
    kinds = [item.kind == "breaks_rule" for item in table.mismatches]
    why = "Rule" if all(kinds) else "Likely reason or rule" if any(kinds) else "Likely reason"
    head = ("What", "Row", "Column", _GIVEN, _HERE, why)
    used = [index for index in range(len(head)) if index < 2 or any(row[index] for row in rows)]
    listed = _table([head[index] for index in used], [[row[index] for index in used] for row in rows])
    title = report._rows_title(table).capitalize()
    return f"<h3>{title}</h3><p class='about'>A sample of them.</p>{listed}{rest}"


def _where_rows_went(table: TableResult) -> str:
    """From the rows of a transformation's input to those in the table, one rule at a time."""
    if table.rows_in is None:
        return ""
    kept = table.rows_in + sum(n for _, n in table.added) - sum(n for _, n in table.removed)
    lines = [(f"Rows from {name}", f"{count:,}") for name, count in table.parts]
    lines.append(("Rows in the input", f"{table.rows_in:,}"))
    lines += [(f"Added by {join}, which finds several rows for one", f"{count:+,}") for join, count in table.added]
    lines += [(f"Removed by {rule}", f"{-count:,}" if count else "0") for rule, count in table.removed]
    wanted, there, _ = _rows_counted(table)
    if table.summed:
        lines.append(("Rows kept", f"{kept:,}"))
        if wanted != "-":
            kept = int(wanted.replace(",", ""))
            lines.append(("Summed into groups", wanted))
    else:
        lines.append(("Rows expected", f"{kept:,}"))
    lines += [(f"Of the kept rows, without a match in {name}", f"{count:,}") for name, count in table.unmatched]
    if there != "-":
        left = int(there.replace(",", "")) - kept
        lines.append((f"Rows in {_HERE}", there))
        lines.append(("Difference", f"{left:+,}" if left else "0"))
    rows = [(_text(what), _text(count)) for what, count in lines]
    return "<h3>Where the rows went</h3>" + _table(("Step", "Rows"), rows, numbers=(1,))


def _details(table: TableResult, saved_to: str | None) -> str:
    seconds = (table.finished_at - table.started_at).total_seconds()
    made_from = "Made from" if table.transformed else "Source"
    source = " + ".join(table.inputs) if table.transformed and len(table.inputs) > 1 else table.source
    facts = [(made_from, source)] if table.compared else []
    facts += [(_HERE, table.target), ("Checked in", _duration(seconds))]
    if table.cutoff:
        facts.append(("Cut-off", table.cutoff))
    if table.rechecked:
        facts.append(("Checked twice", "this is the second result"))
    parts = [_facts(facts), _where_rows_went(table), "<h3>Checks</h3>", _checks_table(table)]
    parts += [_rules(check) for check in table.checks]
    parts += [_schema_problems(check) for check in table.checks]
    parts.append(_differing_rows(table, saved_to))
    parts += [_totals(check) for check in table.checks]
    if table.not_compared:
        rows = [(_text(column), _text(why)) for column, why in table.not_compared]
        parts += ["<h3>Columns not compared</h3>", _table(("Column", "Why"), rows)]
    return "".join(parts)


def _facts(facts: Iterable[tuple[str, str]]) -> str:
    items = "".join(f"<div><dt>{_text(name)}</dt><dd>{_text(value)}</dd></div>" for name, value in facts)
    return f"<dl class='facts'>{items}</dl>"


def _item(table: TableResult, saved_to: str | None, one_source: bool) -> str:
    # With one connection the title names it, so the lines don't repeat it.
    source = table.source.split(": ", 1)[-1] if one_source else table.source
    # The table under test comes first, and for a load that is known by its name in the source.
    first, second = (table.target, f"from {source}") if table.transformed else (source, table.target)
    if not table.compared:
        first, second = table.target, "rules"
    counts = zip(_COLUMNS[2:5], _rows_counted(table), strict=True)
    numbers = "".join(
        f"<span class='number'><span class='label'>{title}</span>{_text(value)}</span>" for title, value in counts
    )
    opened = " open" if table.status in _BROKEN else ""
    return (
        f"<details data-status='{table.status.value}'{opened}><summary class='row'><span>{_status(table.status)}</span>"
        f"<span class='name'><b>{_text(first)}</b><span>{_text(second)}</span></span>{numbers}"
        f"<span>{_text(_reason(table)) or 'Everything matches'}</span><span></span></summary>"
        f"<div class='inside'>{_details(table, saved_to)}</div></details>"
    )


def _items(run: RunResult, one_source: bool) -> Iterable[str]:
    """The tables, with a line above each step when there are several."""
    names, step = report.steps(run), 0
    for table in report._failed_first(run):
        if names and table.step != step:
            step = table.step
            yield f"<h3 class='step'>{_text(names[step])}</h3>"
        yield _item(table, run.saved_to, one_source)


def _completed(table: TableResult) -> set[str]:
    """The checks that ran to their end and compared something."""
    return {
        check.check
        for check in table.checks
        if check.check in _CHECKS
        and check.status is not Status.ERROR
        and not check.message.startswith("No columns can be compared")
    }


def _compared(run: RunResult) -> str:
    """What was compared, in words. Only checks that completed are claimed."""
    done = [_completed(table) for table in run.tables]
    ran = set().union(*done) if done else set()
    words = dict(_CHECKS)
    with_rows = sum("rows" in checks for checks in done)
    if with_rules := sum("rules" in checks for checks in done):
        words["rules"] += "" if with_rules == len(run.tables) else f" (in {with_rules} of {len(run.tables)} tables)"
    if with_rows < len(run.tables):
        words["rows"] = f"{words['rows']} (in {with_rows} of {len(run.tables)} tables only)"
    listed = "; ".join(words[name] for name in _CHECKS if name in ran)
    lines = [f"Checks that completed: {listed}." if listed else "Nothing was compared: no check completed."]
    rows = []
    for table, completed in zip(run.tables, done, strict=True):
        notes = []
        unfinished = [check.check for check in table.checks if check.check not in completed]
        if not completed:
            notes.append("nothing was compared")
        elif unfinished:
            notes.append(f"didn't complete: {', '.join(dict.fromkeys(unfinished))}")
        if not table.compared:
            notes.append("only its rules were checked: it wasn't compared with another table")
        elif left := [name for name in METRICS if name not in table.metrics]:
            notes.append(f"not validated: {', '.join(left)}")
        if table.rows_skipped:
            notes.append(table.rows_skipped)
        elif completed and "rows" not in completed and table.compared:
            notes.append("the rows weren't compared")
        if table.rows_columns:
            notes.append(f"rows compared in these columns only: {', '.join(table.rows_columns)}")
        notes += [
            f"{side} filter: {text}"
            for side, text in (("source", table.source_filter), (_HERE, table.target_filter))
            if text
        ]
        if table.cutoff:
            notes.append(f"only rows with {table.cutoff}")
        if table.ignored:
            notes.append(f"ignored columns: {', '.join(table.ignored)}")
        notes += [
            f"{check.check} tolerance: {check.tolerance}"
            for check in table.checks
            if check.tolerance not in (None, "", "0", "0%")
        ]
        if table.not_compared:
            notes.append(f"columns not compared: {', '.join(column for column, _ in table.not_compared)}")
        if notes:
            rows.append((table.name, "; ".join(notes)))
    if rows:
        cells = [tuple(map(_text, row)) for row in rows]
        table_of = _table(("Table", "Limits of the comparison"), cells)
        return f"<p>{_text(lines[0])}</p><div class='panel'>{table_of}</div>"
    if run.tables:
        lines.append("Every column and row of each table was compared, without filters or tolerances.")
    return "".join(f"<p>{_text(line)}</p>" for line in lines)


def _verdict(run: RunResult) -> str:
    """The share of tables with each status, as a bar and in words."""
    forgotten = sum(item.side == "source" and not item.expected for item in run.not_checked)
    order = (Status.PASS, Status.FAIL, Status.ERROR, Status.WARN)
    counts = [(status, sum(table.status is status for table in run.tables)) for status in order]
    bar = "".join(f"<span class='{s.value}' style='flex:{count}'></span>" for s, count in counts if count)
    words = {
        Status.PASS: "passed" if _is_ruled(run) else "matched",
        Status.WARN: "with a warning",
        Status.FAIL: "failed" if _is_ruled(run) else "differ",
        Status.ERROR: "couldn't be checked",
    }
    legend = "".join(f"<li class='{s.value}'><b>{count:,}</b>{_text(words[s])}</li>" for s, count in counts if count)
    legend += f"<li><b>{forgotten:,}</b>left without a check</li>" if forgotten else ""
    return f"<div class='bar' aria-hidden='true'>{bar}</div><ul class='legend'>{legend}</ul>"


def _rows_in_all(run: RunResult) -> list[tuple[str, str]]:
    """The rows of all tables together, when every table has been counted."""
    counted = [_rows_counted(table) for table in run.tables]
    if not counted or any("-" in rows[:2] for rows in counted):
        return []
    source, target = (sum(int(rows[side].replace(",", "")) for rows in counted) for side in (0, 1))
    return [(_ROWS_GIVEN, f"{source:,}"), (f"Rows in {_HERE}", f"{target:,}")]


def _rules_in_all(run: RunResult) -> list[tuple[str, str]]:
    """How many of all rules hold."""
    measures = [m for table in run.tables for c in table.checks if c.check == "rules" for m in c.measures[1:]]
    held = sum(measure.status is Status.PASS for measure in measures)
    return [("Rules that hold", f"{held:,} of {len(measures):,}")] if measures else []


def _words(run: RunResult) -> dict[str, str]:
    """What the marks stand for: a transformation is compared with what it should give, not with a source."""
    expected = any(table.transformed for table in run.tables) or not any(table.compared for table in run.tables)
    return {
        _HERE: "Databricks" if run.platform == "databricks" else "Fabric",
        _ROWS_GIVEN: "Rows expected" if expected else "Rows in source",
        _GIVEN: "Expected" if expected else "Source",
        _GIVEN_COLUMN: "expected column" if expected else "source column",
        _GIVEN_ROWS: "expected rows" if expected else "source",
    }


def to_page(run: RunResult) -> str:
    """The run as one self-contained HTML page."""
    written = _page(run)
    for mark, word in _words(run).items():
        written = written.replace(mark, word)
    return written


def _page(run: RunResult) -> str:
    title = _title(run)
    started = run.started_at.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S")
    chosen = {name for table in run.tables for name in table.metrics}
    some = f"{len(chosen)} of {len(METRICS)}"
    facts = [
        ("Started", f"{started} UTC"),
        ("Took", _duration((run.finished_at - run.started_at).total_seconds())),
        *_rows_in_all(run),
        *([("Metrics", f"all {len(METRICS)}" if len(chosen) == len(METRICS) else some)] if chosen else []),
        *_rules_in_all(run),
        *([("Notebook", run.notebook)] if run.notebook else []),
    ]
    statuses = dict.fromkeys(table.status for table in report._failed_first(run))
    options = "".join(f"<option value='{status.value}'>{_WORDS[status]}</option>" for status in statuses)
    head = "".join(
        f"<span{' class=number' if 2 <= index <= 4 else ''}>{name}</span>" for index, name in enumerate(_COLUMNS)
    )
    one_source = len(_connections(run)) == 1
    body = [
        f"<div class='brand'>{_LOGO}dqparity<span class='soft'>Data quality report</span></div>",
        f"<div class='panel top'><h1>{_text(title)}</h1>",
        f"<p class='outcome'>{_text(_outcome(run))}</p>",
        _verdict(run),
        f"{_facts(facts)}</div>",
        *(["<h2>Metrics</h2><p class='soft'>How many tables passed each one.</p>", _metrics(run)] if chosen else []),
        "<h2>Tables</h2><p class='soft'>Open a table to see every check on it. "
        + (
            "Start at the first step with an error.</p>"
            if report.steps(run)
            else "Those that need a look come first.</p>"
        ),
        "<div class='filter' id='filter' hidden><label>Show <select><option value=''>all tables</option>"
        f"{options}</select></label><label>Name <input type='search'></label></div>",
        f"<div class='panel tables'><div class='row head'>{head}<span></span></div>",
        *_items(run, one_source),
        "</div>",
    ]
    if run.not_checked:
        rows = [
            (_text(item.table), "Source" if item.side == "source" else _HERE, _text(item.reason))
            for item in run.not_checked
        ]
        body += ["<h2>Not checked</h2>", f"<div class='panel'>{_table(('Table', 'Where', 'Reason'), rows)}</div>"]
    body += ["<h2>What was compared</h2>", _compared(run)]
    saved = f"<p>{_text(report._saved_text(run.saved_to))}</p>" if run.saved_to else ""
    body.append(f"<footer>{saved}<p>{_text(f'dqparity {run.package_version}, run {run.run_id}')}</p></footer>")
    return (
        "<!DOCTYPE html>\n<html lang='en'><head><meta charset='utf-8'>"
        "<meta name='viewport' content='width=device-width, initial-scale=1'>"
        f"<title>{_text(title)}</title><style>{_STYLE}</style></head><body><div class='page'>"
        + "\n".join(body)
        + f"</div><script>{_SCRIPT}</script></body></html>\n"
    )
