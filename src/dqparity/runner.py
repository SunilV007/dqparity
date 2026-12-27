"""Runs the checks: cut-off, threads, re-check, saving and stopping."""

from __future__ import annotations

import logging
import re
import threading
import time
import uuid
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime, tzinfo
from decimal import Decimal
from pathlib import Path
from typing import Any, Literal
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from . import __version__, checks, config, duplicates, mapping, page, platforms, rows, store, transform
from . import report as summary
from .compare import pair_columns
from .connections import open_side, sign_in
from .connections.spark_table import SparkSide
from .dialects.base import shared_encoding
from .errors import CheckFailed, ConfigError, DQParityError, LoginFailed, describe
from .history import History
from .mapping import TableMap
from .model import (
    METRICS,
    CheckResult,
    CheckSpec,
    Column,
    ConnectionSpec,
    CutoffSpec,
    Family,
    Metric,
    NotChecked,
    Pair,
    Pairing,
    Relation,
    RunResult,
    Settings,
    Side,
    SideSpec,
    Status,
    TableResult,
    TableSpec,
    Tolerance,
    Window,
)
from .rulebook import RuleBook
from .transform import ExpectedSide, Transformations

Opener = Callable[[SideSpec], Side]
CheckKind = Literal["schema", "row_count", "duplicates", "totals", "rows"]

_log = logging.getLogger("dqparity")
_print_lock = threading.Lock()
_sleep = time.sleep

_BROKEN = (Status.FAIL, Status.ERROR)
_SIGN_IN_WAIT = 10.0


def run(
    checks: str | Path | Mapping[str, Any] | Sequence[Any] | TableMap | Transformations,
    settings: str | Path | Mapping[str, Any] | Settings | None = None,
    *,
    metrics: str | Sequence[str] | None = None,
    variables: Mapping[str, str] | None = None,
    results: bool | str | None = None,
    raise_on_fail: bool | None = None,
    max_parallel: int | None = None,
    spark: Any = None,
    verbose: bool = True,
    report: str | Path | None = None,
) -> RunResult:
    """Check every table and return what was found.

    `metrics` chooses what is validated: "full" for everything, or a list of schema, row_count, duplicates, nulls, sum,
    min, max, text_length and rows. Left out, a check file's own list counts, and everything where it has none.
    `max_parallel` is how many tables are checked at once: 4, or 10 when a connection is read through a pipeline.
    `results` overrides where results go: False saves nothing, True saves, a text saves to that schema.
    `checks` can also be a table map, a map file, the tables of `transformations()`, or a list of these: then one
    report shows the load and what was made from it, step by step. `report` is an .html file that
    the run is written to.
    """
    # 1. Read every file, so that a config problem surfaces before any query runs.
    loaded, specs, not_checked = _load(checks, settings, variables)
    specs = config.choose_metrics(specs, metrics)
    _refuse_self_comparison(specs)
    report_path = None if report is None else page.prepare(report)

    # 2. Sign in once per connection, so that a wrong password isn't sent again for every table.
    spark = platforms.get_spark(spark)
    started = _now()
    loaded, broken = _sign_in(specs, loaded, spark)
    if verbose:
        for name, connection in loaded.connections.items():
            if connection.note:
                _say(f"{name}: {connection.note}.")
    if max_parallel is None:
        # A step through a pipeline takes half a minute however many queries it holds.
        used = (loaded.connections.get(side.connection or "") for spec in specs for side in (spec.source, spec.target))
        piped = any(connection and connection.driver in ("pipeline", "copy") for connection in used)
        piped = piped or any(spec.source.relation.copy is not None for spec in specs)
        max_parallel = 10 if piped else 4

    # 3 to 5. Check the tables, each with its own re-check.
    tables = _run_all(specs, lambda side: open_side(side, loaded, spark), broken, max_parallel, verbose)
    _link(specs, tables)
    outcome = _run_result(started, tables, not_checked)

    # 6. Save, summarise, stop.
    save_error = _save(outcome, loaded, results, spark)
    page_error = None if report_path is None else _write_page(outcome, report_path)
    if verbose:
        _print_summary(outcome, save_error)
    _stop_if_needed(outcome, raise_on_fail, save_error, page_error)
    return outcome


def _load(
    checks_source: Any, settings: Any, variables: Mapping[str, str] | None
) -> tuple[Settings, list[TableSpec], list[NotChecked]]:
    if isinstance(checks_source, list | tuple) and any(
        isinstance(item, Transformations) or mapping.as_map(item) is not None for item in checks_source
    ):
        return _load_all(checks_source, settings, variables)
    if isinstance(checks_source, Transformations):
        checks_source = checks_source.documents()
    table_map = mapping.as_map(checks_source)
    if table_map is not None:
        return table_map.for_run(settings, variables)
    if not isinstance(settings, Settings):
        found = config.find_settings(checks_source) if settings is None else settings
        settings = config.load_settings(found, variables)
    return settings, config.load_checks(checks_source, settings, variables), []


def _load_all(
    items: Sequence[Any], settings: Any, variables: Mapping[str, str] | None
) -> tuple[Settings, list[TableSpec], list[NotChecked]]:
    """Several loads and transformations in one run. The transformations use the settings of the loads."""
    maps = {index: found for index, item in enumerate(items) if (found := mapping.as_map(item)) is not None}
    specs: dict[int, list[TableSpec]] = {}
    not_checked: list[NotChecked] = []
    shared: Settings | None = None
    for index, table_map in maps.items():
        used, specs[index], left = table_map.for_run(settings, variables)
        not_checked += left
        if shared is None:
            shared = used
            continue
        clash = [n for n, c in used.connections.items() if shared.connections.get(n, c) != c]
        if clash:
            raise ConfigError(
                f"The loads use different settings for the connection {clash[0]}. Give all of them in settings."
            )
        shared = replace(shared, connections={**shared.connections, **used.connections})
    if shared is None:
        shared = settings if isinstance(settings, Settings) else config.load_settings(settings, variables)
    for index, item in enumerate(items):
        if index not in maps:
            documents = item.documents() if isinstance(item, Transformations) else item
            specs[index] = config.load_checks(documents, shared, variables)
    named: dict[str, TableSpec] = {}
    for spec in _with_rules([spec for index in range(len(items)) for spec in specs[index]]):
        if spec.name.casefold() in named:  # such as customers of two sources: their names here tell them apart
            spec = replace(spec, name=spec.target.relation.what)
        if spec.name.casefold() in named:
            raise ConfigError(f"{spec.name} is checked twice in this run. Give each table once, or its own name.")
        named[spec.name.casefold()] = spec
    return shared, list(named.values()), not_checked


def _with_rules(specs: Sequence[TableSpec]) -> list[TableSpec]:
    """The tables, where one that only has rules joins the check of the same table, so that it is reported once."""

    def place(spec: TableSpec) -> tuple[str, ...]:
        return tuple(part.casefold() for part in spec.target.relation.table or ())

    found = [spec for spec in specs if spec.compared]
    for spec in (spec for spec in specs if not spec.compared):
        same = [
            index
            for index, other in enumerate(found)
            if place(spec) and place(spec) == place(other) and spec.target.connection == other.target.connection
        ]
        if same:
            other = found[same[0]]
            found[same[0]] = replace(other, rules=(*other.rules, *spec.rules), keys=other.keys or spec.keys)
        else:
            found.append(spec)
    return found


def _refuse_self_comparison(specs: list[TableSpec]) -> None:
    """A table compared with itself always matches, which would say nothing about the load."""

    def what(side: SideSpec) -> tuple[Any, ...]:
        relation = side.relation
        return side.connection, tuple(part.casefold() for part in relation.table or ()), relation.version

    same = [
        spec.name
        for spec in specs
        if any(relation.table and what(side) == what(spec.target) for side, relation in _read_from(spec))
    ]
    if same:
        raise ConfigError(
            f"{', '.join(same)} {'is' if len(same) == 1 else 'are'} compared with itself. "
            "The source and the target are the same table: check both sides."
        )


def _read_from(spec: TableSpec) -> list[tuple[SideSpec, Relation]]:
    """Everything that a table is made from."""
    if not spec.compared:
        return []
    if spec.expect is None:
        return [(spec.source, spec.source.relation)]
    parts = [part.relation for part in spec.expect.union] or [spec.source.relation]
    return [(SideSpec(relation), relation) for relation in (*parts, *(join.relation for join in spec.expect.joins))]


def _link(specs: Sequence[TableSpec], tables: Sequence[TableResult]) -> None:
    """Say which tables of the run each one is made from, so that a report can start at the first that is wrong."""

    def parts_of(relation: Relation) -> tuple[str, ...]:
        return tuple(part.casefold() for part in relation.table or ())

    def is_same(first: tuple[str, ...], second: tuple[str, ...]) -> bool:
        shorter = min(len(first), len(second))
        return first == second or (shorter > 1 and first[-shorter:] == second[-shorter:])

    def reads(relation: Relation, table: tuple[str, ...]) -> bool:
        if relation.table:
            return is_same(parts_of(relation), table)
        name = ".".join(table[-2:])
        text = (relation.query or "").replace("`", "").casefold()
        return len(table) > 1 and re.search(rf"(?<![\w]){re.escape(name)}(?![\w])", text) is not None

    made = [parts_of(spec.target.relation) if spec.target.connection is None else () for spec in specs]
    inputs: list[list[int]] = []
    for number, (spec, result) in enumerate(zip(specs, tables, strict=True)):
        relations = [relation for _, relation in _read_from(spec)] if spec.expect else []
        result.inputs = tuple(dict.fromkeys(relation.what for relation in relations))
        inputs.append(
            [
                other
                for other, table in enumerate(made)
                if other != number and table and any(reads(relation, table) for relation in relations)
            ]
        )
    loaded = [spec.expect is None and spec.compared for spec in specs]
    if any(loaded):  # the load is a step of its own
        for is_loaded, table in zip(loaded, tables, strict=True):
            table.step = 1 if is_loaded else 2
    for _ in specs:  # a table's step is settled after as many rounds as there are steps before it
        for number, others in enumerate(inputs):
            if others:
                later = 1 + max(tables[other].step for other in others)
                tables[number].step = min(1 + len(specs), max(later, tables[number].step))
    for number in sorted(range(len(specs)), key=lambda number: tables[number].step):
        first: list[str] = []
        for other in (tables[other] for other in inputs[number]):
            first += other.broken_inputs or ([other.target] if other.status in _BROKEN else [])
        tables[number].broken_inputs = tuple(dict.fromkeys(first))


def _sign_in(specs: list[TableSpec], settings: Settings, spark: Any) -> tuple[Settings, dict[str, Exception]]:
    """Sign in to every connection the tables use.

    Returns the settings with what signing in found out, and why each unusable connection failed.
    """
    sides = (side for spec in specs for side in (spec.source, spec.target))
    # Power Query signs in by itself.
    used = (side.connection for side in sides if side.relation.power_query is None)
    names = list(dict.fromkeys(name for name in used if name and name in settings.connections))
    if not names:
        return settings, {}
    with ThreadPoolExecutor(max_workers=len(names), thread_name_prefix="dqparity-sign-in") as pool:
        outcomes = list(pool.map(lambda name: _signed_in(settings.connections[name], spark), names))
    connections, broken = dict(settings.connections), {}
    for name, outcome in zip(names, outcomes, strict=True):
        if isinstance(outcome, ConnectionSpec):
            connections[name] = outcome
        else:
            broken[name] = outcome
    return replace(settings, connections=connections), broken


def _signed_in(connection: ConnectionSpec, spark: Any) -> ConnectionSpec | Exception:
    try:
        try:
            return sign_in(connection, spark)
        except (LoginFailed, ConfigError):
            raise  # trying again can't help, and repeated refusals get a login locked
        except Exception:
            _sleep(_SIGN_IN_WAIT)
            return sign_in(connection, spark)
    except Exception as error:
        _log.debug("Signing in to %s failed", connection.name, exc_info=True)
        return error


def _run_all(
    specs: list[TableSpec], opener: Opener, broken: Mapping[str, Exception], max_parallel: int, verbose: bool
) -> list[TableResult]:
    def check(spec: TableSpec) -> TableResult:
        table = _check_table(spec, opener, broken)
        if verbose:
            _say(summary.table_line(table))
        return table

    with ThreadPoolExecutor(max_workers=max(1, max_parallel), thread_name_prefix="dqparity") as pool:
        return list(pool.map(check, specs))


def _check_table(spec: TableSpec, opener: Opener, broken: Mapping[str, Exception]) -> TableResult:
    """Check one table, unless signing in to one of its connections already failed."""
    names = (spec.source.connection, spec.target.connection)
    error = next((broken[name] for name in names if name and name in broken), None)
    if error is None:
        return run_table(spec, opener)
    message = describe(error)

    def refuse(side: SideSpec) -> Side:
        raise DQParityError(message)  # a new one each time: threads mustn't share an exception

    return run_table(replace(spec, recheck=False), refuse)


def _run_result(started: datetime, tables: list[TableResult], not_checked: list[NotChecked]) -> RunResult:
    platform = platforms.detect()
    return RunResult(
        run_id=str(uuid.uuid4()),
        started_at=started,
        finished_at=_now(),
        tables=tables,
        platform=platform.name,
        workspace=platform.workspace,
        notebook=platform.notebook,
        run_ref=platform.run_ref,
        package_version=__version__,
        not_checked=not_checked,
    )


def _save(run: RunResult, settings: Settings, results: bool | str | None, spark: Any) -> Exception | None:
    """Save the results when asked to. A failure is returned, so that the outcome isn't lost."""
    wanted = settings.save_results if results is None else results is not False
    if not wanted:
        return None
    schema = results if isinstance(results, str) else settings.results_schema
    try:
        if spark is None:
            raise DQParityError("Saving results needs a Spark session. Pass spark=, or results=False.")
        run.saved_to = store.save(run, spark, schema, settings.results_prefix)
    except Exception as error:
        _log.warning("Results weren't saved: %s", describe(error))
        _log.debug("Saving results failed", exc_info=True)
        return error
    return None


def _write_page(run: RunResult, path: Path) -> Exception | None:
    """Write the report page. A failure is returned, like a failure to save the results."""
    try:
        run.save(path)
    except Exception as error:
        _log.warning("The report wasn't written: %s", describe(error))
        _log.debug("Writing the report failed", exc_info=True)
        return error
    return None


def _print_summary(run: RunResult, save_error: Exception | None) -> None:
    _say(summary.to_text(run))
    if save_error is not None:
        _say(f"WARNING: the results weren't saved. {summary.one_line(describe(save_error))}")


def _stop_if_needed(
    run: RunResult, raise_on_fail: bool | None, save_error: Exception | None, page_error: Exception | None = None
) -> None:
    broken = [table for table in run.tables if table.status in _BROKEN]
    stopping = [table for table in broken if (table.stop_on_fail if raise_on_fail is None else raise_on_fail)]
    if stopping:
        names = ", ".join(table.name for table in broken)
        # `from None` here and below: a traceback would show the engine's unmasked message.
        raise CheckFailed(f"{len(broken)} of {len(run.tables)} tables didn't pass: {names}.", run) from None
    failed_save = [("the results weren't saved", save_error), ("the report wasn't written", page_error)]
    for what, problem in failed_save:
        if problem is None:
            continue
        error = DQParityError(f"The checks ran, but {what}. {describe(problem)}")
        error.result = run  # type: ignore[attr-defined]
        raise error from None


def run_table(spec: TableSpec, opener: Opener) -> TableResult:
    """Check one table, and check it once more when it fails or errors."""
    result, window = _attempt(spec, opener, None)
    if not (spec.recheck and _worth_rechecking(result)):
        return result
    _sleep(spec.recheck_wait.total_seconds())
    result, _ = _attempt(spec, opener, window)
    result.rechecked = True
    return result


def _worth_rechecking(result: TableResult) -> bool:
    """A wrong schema and a broken rule stay as they are, so only other failures are worth a second look."""
    return any(
        check.status in _BROKEN and (check.check not in ("schema", "rules", "history") or check.status is Status.ERROR)
        for check in result.checks
        if check.check != "schema"
    )


@dataclass
class _Attempt:
    """One pass over a table, keeping what was found before anything went wrong."""

    spec: TableSpec
    result: TableResult
    window: Window | None
    stage: str = "setup"

    def check(self, source: Side, target: Side) -> None:
        encoding = shared_encoding(source.dialect, target.dialect)
        source.dialect, target.dialect = source.dialect.using(encoding), target.dialect.using(encoding)
        cutoff = self.spec.cutoff
        by_time = cutoff is not None and not isinstance(cutoff.at, Decimal | int | float)
        columns, now = _read_columns(source, target, clock=self.window is None and by_time)
        pairing = pair_columns(*columns, self.spec.rename, self.spec.ignore, self.spec.time_zone)
        self.result.not_compared = list(pairing.not_compared)
        if self.window is None:
            self.window = _window(self.spec, source, target, *columns, pairing, now)
        self.result.cutoff = self.window.label

        # A table has at most one check of each kind.
        wanted = {check.kind: check for check in self.spec.checks}
        if schema := wanted.pop("schema", None):
            self.stage = "schema"
            found = checks.check_schema(schema, pairing, source.calculated if isinstance(source, ExpectedSide) else ())
            self.result.checks.append(found)
            if isinstance(source, ExpectedSide):
                transform.explain_schema(found, source.gaps(pairing), pairing)
        if isinstance(source, ExpectedSide):
            self.result.not_compared += source.gaps(pairing)
        if wanted:
            self._compare_data(source, target, pairing, self.window, wanted)

    def _compare_data(
        self, source: Side, target: Side, pairing: Pairing, window: Window, wanted: Mapping[CheckKind, CheckSpec]
    ) -> None:
        row_count, totals_check = wanted.get("row_count"), wanted.get("totals")
        rows_check, repeats_check = wanted.get("rows"), wanted.get("duplicates")
        self.stage = next(kind for kind in ("row_count", "duplicates", "totals", "rows") if kind in wanted)
        pairs = list(pairing.pairs)
        summed = checks.select_pairs(pairs, totals_check.columns)[0] if totals_check else []
        # Both at once: through a pipeline, queries that wait together cost one step.
        with ThreadPoolExecutor(max_workers=3, thread_name_prefix="dqparity-read") as pool:
            # The input is counted whole, so with a cut-off the numbers wouldn't add up. A join is always looked at.
            whole = row_count is not None and not window.before_source
            counts = isinstance(source, ExpectedSide) and (whole or self.spec.expect.joins)  # type: ignore[union-attr]
            sorting = pool.submit(source.account) if isinstance(source, ExpectedSide) and counts else None
            adding = pool.submit(checks.read_totals, source, target, summed, window, totals_check)
            looking = pool.submit(self._duplicates, source, target, pairing, window, wanted) if repeats_check else None
            totals = adding.result()
            repeated = looking.result() if looking else None
            accounting = sorting.result() if sorting else None

        changed = _changed_since(source, window, totals) if row_count or totals_check or repeats_check else None
        counted = None
        if row_count:
            self.stage = "row_count"
            counted = checks.check_row_count(row_count, totals, changed)
            if accounting and whole:
                transform.explain_row_count(counted, accounting)
                self.result.rows_in, self.result.removed = accounting.rows, accounting.removed
                self.result.parts = tuple((name, rows) for name, rows, _ in accounting.parts)
                self.result.added, self.result.unmatched = accounting.added, accounting.unmatched
            self.result.checks.append(counted)
        if repeated:
            self.stage = "duplicates"
            duplicates.settle(repeated, totals, changed)
            self.result.checks.append(repeated)
        added_up = None
        if totals_check:
            self.stage = "totals"
            added_up = checks.check_totals(totals_check, totals, pairs, changed, show_values=self.spec.show_values)
            if added_up.message == checks.NO_SUCH_COLUMN and len(wanted) > 1:
                added_up.status = Status.PASS  # the table's other checks did compare something
            self.result.checks.append(added_up)
        if rows_check:
            self.stage = "rows"
            outcome = self._match_rows(source, target, pairing, window, rows_check, totals)
            if accounting and whole:
                transform.explain_sources(outcome, accounting)
            if added_up and outcome.near and not (outcome.different or outcome.partial):
                _explain(added_up, f"{checks.counted(outcome.near, 'row')} with numbers that are off as allowed")
            if outcome.in_flight and not (outcome.different or outcome.partial):
                matched = checks.select_pairs(pairs, rows_check.columns)[0]
                covered = {pair.name for pair in matched} | {_key(pairing, name).name for name in self.spec.keys}
                noun = "row" if outcome.in_flight == 1 else "rows"
                because = f"{outcome.in_flight:,} {noun} that changed after the cut-off"
                for check in (counted, repeated):
                    if check:
                        _explain(check, because)
                # A column that rows didn't compare could really differ, so then the totals stay as they are.
                if added_up and covered.issuperset(pair.name for pair in summed):
                    _explain(added_up, because)
        if accounting:
            transform.explain_joins(counted or self.result.checks[-1], accounting, self.spec)

    def keep_rules(self, table: Side, opener: Opener, opened: list[Side]) -> None:
        """Check the table's own rules. They look at all of it, whatever the cut-off."""
        spec = self.spec
        others: dict[Relation, Side] = {}
        for rule in spec.rules:
            if rule.other is not None and rule.other not in others:
                others[rule.other] = opener(SideSpec(rule.other, spec.target.connection))
                opened.append(others[rule.other])
        book = RuleBook(
            table,
            spec.rules,
            others.__getitem__,
            keys=spec.keys,
            time_zone=spec.time_zone,
            show_values=spec.show_values,
            show_keys=spec.show_keys,
        )
        result, mismatches = book.check()
        self.result.checks.append(result)
        self.result.mismatches += mismatches

    def _duplicates(
        self, source: Side, target: Side, pairing: Pairing, window: Window, wanted: Mapping[CheckKind, CheckSpec]
    ) -> CheckResult:
        """A failure is this check's own result, so that the other checks still run."""
        try:
            result, mismatches = duplicates.check_duplicates(
                wanted["duplicates"],
                source,
                target,
                list(pairing.pairs),
                [_key(pairing, name) for name in self.spec.keys],
                window,
                show_values=self.spec.show_values,
                show_keys=self.spec.show_keys,
                sample="rows" not in wanted,  # the rows check lists them itself
            )
        except Exception as error:
            _log.debug("Looking for duplicates in %s failed", self.spec.name, exc_info=True)
            return CheckResult("duplicates", Status.ERROR, describe(error))
        self.result.mismatches += mismatches
        return result

    def _match_rows(
        self, source: Side, target: Side, pairing: Pairing, window: Window, check: CheckSpec, totals: checks.Totals
    ) -> rows.RowsOutcome:
        expect = self.spec.expect
        outcome = rows.check_rows(
            check,
            source,
            target,
            list(pairing.pairs),
            [_key(pairing, name) for name in self.spec.keys],
            window,
            (int(totals.source[None, "rows"]), int(totals.target[None, "rows"])),
            show_values=self.spec.show_values,
            show_keys=self.spec.show_keys,
            causes=source.causes if isinstance(source, ExpectedSide) else None,
            near=expect.tolerance if expect and (expect.totals or expect.tolerance != Tolerance()) else None,
        )
        if isinstance(source, ExpectedSide) and outcome.different and (ties := source.ties()):
            noun = "key has" if ties == 1 else "keys have"
            outcome.result.message += (
                f". {ties:,} {noun} several newest rows that differ, so which one is right can't be told: "
                "add a column to keep_latest"
            )
        self.result.checks.append(outcome.result)
        self.result.mismatches += outcome.mismatches
        return outcome


def _attempt(spec: TableSpec, opener: Opener, window: Window | None) -> tuple[TableResult, Window | None]:
    started = _now()
    result = TableResult(
        name=spec.name,
        source=_label(spec.source),
        target=_label(spec.target),
        status=Status.PASS,
        checks=[],
        mismatches=[],
        not_compared=[],
        started_at=started,
        finished_at=started,
        stop_on_fail=spec.stop_on_fail,
        source_filter=spec.source.relation.filter,
        target_filter=spec.target.relation.filter,
        ignored=tuple(sorted(spec.ignore)),
        rows_skipped=_rows_skipped(spec),
        metrics=_metrics(spec),
        rows_columns=tuple(name for check in spec.checks if check.kind == "rows" for name in check.columns or ()),
        compared=spec.compared,
        transformed=spec.expect is not None,
        summed=bool(spec.expect and spec.expect.totals),
    )
    attempt = _Attempt(spec, result, window)
    opened: list[Side] = []
    target: Side | None = None
    history: History | None = None
    try:
        for side_spec in (*(side for side, _ in _read_from(spec)), spec.target):
            opened.append(opener(side_spec))
        source, target = opened[0], opened[-1]
        if not spec.compared:
            attempt.stage = "rules"
        elif spec.expect is not None:
            read = [side for side in opened[:-1] if isinstance(side, SparkSide)]
            joins = len(spec.expect.joins)
            source = ExpectedSide(read[: len(read) - joins], read[len(read) - joins :], target, spec)
            if spec.expect.history is not None:
                attempt.stage = "history"
                history = History(target, spec.expect.history, spec.keys)
                source.without(history.names)
                whole = target.relation
                condition = " AND ".join(f"({part}\n)" for part in (whole.filter, history.current) if part)
                target.relation = replace(whole, filter=condition)
                result.target_filter = f"current rows, {' '.join(history.current.split())}"
                attempt.stage = "setup"
        result.source, result.target = source.label, target.label
        result.source_version, result.target_version = source.version, target.version
        if spec.compared:
            attempt.check(source, target)
        if history is not None and target is not None and isinstance(source, ExpectedSide):
            attempt.stage = "history"
            there = {column.name.casefold() for column in target.columns()}
            found, mismatches = history.check([name for name in source.compared if name.casefold() in there])
            result.checks.append(found)
            result.mismatches += mismatches
            target.relation = whole  # the rules look at every version
    except Exception as error:
        _log.debug("Table %s failed", spec.name, exc_info=True)
        result.checks.append(CheckResult(attempt.stage, Status.ERROR, describe(error)))
    try:
        if spec.rules and target is not None:
            attempt.keep_rules(target, opener, opened)
    except Exception as error:
        _log.debug("The rules of %s failed", spec.name, exc_info=True)
        result.checks.append(CheckResult("rules", Status.ERROR, describe(error)))
    finally:
        _close(opened)
    result.status = Status.worst(check.status for check in result.checks)
    result.finished_at = _now()
    return result, attempt.window


def _metrics(spec: TableSpec) -> tuple[str, ...]:
    """What the table is validated for, by the names that `metrics` takes."""
    kinds = {check.kind: check for check in spec.checks}
    totals = kinds["totals"].metrics if "totals" in kinds else ()
    return tuple(
        name
        for name, kind in METRICS.items()
        if kind in kinds and (kind != "totals" or totals is None or name in totals)
    )


def _rows_skipped(spec: TableSpec) -> str | None:
    """Why this table's rows aren't compared one by one, so that a run never looks stronger than it is."""
    words = {
        "schema": "the columns",
        "row_count": "the number of rows",
        "duplicates": "the repeated rows",
        "totals": "the totals",
    }
    kinds = {check.kind for check in spec.checks}
    if "rows" in kinds or not spec.compared:
        return None
    compared = [text for kind, text in words.items() if kind in kinds]
    last = compared.pop() if compared else "nothing"
    listed = f"{', '.join(compared)} and {last}" if compared else last
    return f"the rows check is switched off: only {listed} {'was' if len(kinds) == 1 else 'were'} compared"


def _read_columns(source: Side, target: Side, clock: bool) -> tuple[tuple[list[Column], list[Column]], datetime | None]:
    """Both sides' columns and, when wanted, the source's clock, all at once: a pipeline needs one step for them."""
    with ThreadPoolExecutor(max_workers=3, thread_name_prefix="dqparity-read") as pool:
        first = pool.submit(source.columns)
        time_read = pool.submit(source.now) if clock else None
        second = pool.submit(target.columns)
        # In this order, so that the source's error is the one reported when several reads fail.
        source_columns = first.result()
        now = time_read.result() if time_read else None
        return (source_columns, second.result()), now


def _close(sides: list[Side]) -> None:
    for side in sides:
        try:
            side.close()
        except Exception:
            _log.debug("Closing %s failed", side.label, exc_info=True)


def _label(side: SideSpec) -> str:
    """Names a side that couldn't be opened."""
    name = side.relation.what
    return f"{side.connection}: {name}" if side.connection else name


def _key(pairing: Pairing, name: str) -> Pair:
    pair = pairing.find(name)
    if pair is None:
        reason = next((why for column, why in pairing.not_compared if column.casefold() == name.casefold()), None)
        why = f"it isn't compared ({reason})" if reason else "it isn't a column on both sides"
        raise ConfigError(f"keys names {name}, but {why}. Remove it or fix the name.")
    return pair


def _changed_since(source: Side, window: Window, totals: checks.Totals) -> int | None:
    """How many source rows changed after the cut-off, read only when it could explain a difference."""
    differs = any(totals.source.get(key) != totals.target.get(key) for key in totals.metrics)
    if not (differs and window.since_source):
        return None
    query = source.dialect.totals_query(source.relation, [Metric("rows")], window.since_source)
    return int(source.rows(query)[0][0])


def _explain(result: CheckResult, because: str) -> None:
    """Pass a check whose numbers differ only because of rows that the rows check found to be right."""
    differs = any(
        measure.status in (Status.FAIL, Status.WARN) and measure.source_value != measure.target_value
        for measure in result.measures
    )
    if result.status not in (Status.FAIL, Status.WARN) or not differs:
        return
    result.status = Status.PASS
    result.message = f"explained by {because}"
    result.measures = [
        replace(measure, status=Status.PASS) if measure.status in (Status.FAIL, Status.WARN) else measure
        for measure in result.measures
    ]


def _window(
    spec: TableSpec,
    source: Side,
    target: Side,
    source_columns: list[Column],
    target_columns: list[Column],
    pairing: Pairing,
    now: datetime | None,
) -> Window:
    """The cut-off conditions. `now` is the source's clock, which a cut-off at a number doesn't need."""
    cutoff = spec.cutoff
    if cutoff is None:
        return Window()
    source_column = _find(source_columns, cutoff.source_column)
    target_column = _find(target_columns, cutoff.target_column)
    if target_column is None and (pair := pairing.find(cutoff.target_column)):
        target_column = pair.target
    if source_column is None:
        raise ConfigError(f"The cut-off column {cutoff.source_column} isn't in the source. Fix cutoff.column.")
    if target_column is None:
        raise ConfigError(f"The cut-off column {cutoff.target_column} isn't in the target. Fix cutoff.column.")
    source_value, target_value = resolve_cutoff(cutoff, source_column, target_column, now, spec.time_zone)
    return Window(
        before_source=source.dialect.before(source_column, source_value),
        before_target=target.dialect.before(target_column, target_value),
        since_source=source.dialect.since(source_column, source_value),
        label=f"{source_column.name} before {source_value}",
    )


def _find(columns: list[Column], name: str) -> Column | None:
    exact = next((column for column in columns if column.name == name), None)
    return exact or next((column for column in columns if column.name.casefold() == name.casefold()), None)


def resolve_cutoff(
    cutoff: CutoffSpec, source: Column, target: Column, now: datetime | None, time_zone: str
) -> tuple[Any, Any]:
    """The value the source and the target cut-off columns are compared with.

    A clock reading is a naive datetime, an instant an aware UTC datetime, a day a date, a number a Decimal.
    """
    families = {_cutoff_family(source), _cutoff_family(target)}
    if families == {Family.NUMBER}:
        number = _number_cutoff(cutoff, source)
        return number, number
    if Family.NUMBER in families:
        raise ConfigError(
            f"The cut-off column is a number on one side and a date on the other ({source.name}, {target.name})."
            " Use columns of the same kind."
        )

    # `moment` is the cut-off as the source sees it: its wall clock is the source's, its offset gives the instant.
    moment = _moment(cutoff, source, now, time_zone).replace(microsecond=0)
    if Family.DATE in families:
        # Whole days on both sides, so that the current day is left out of both.
        moment = moment.replace(hour=0, minute=0, second=0)
    clock = moment.replace(tzinfo=None)

    def value(column: Column) -> date | datetime:
        if column.type.family is Family.DATE:
            return clock.date()
        # Text is a copy of what the source holds: moments with their offset or in UTC, or clock readings.
        instant = source.type.instant if column.type.family is Family.TEXT else column.type.instant
        return moment.astimezone(UTC) if instant else clock

    source_value, target_value = value(source), value(target)
    # Between an instant and a clock reading in the target, `time_zone` says what the target's clock readings mean.
    if target.type.instant and not source.type.instant:
        target_value = clock.replace(tzinfo=_zone(time_zone)).astimezone(UTC)
    elif source.type.instant and target.type.family is Family.TIMESTAMP and not target.type.instant:
        target_value = moment.astimezone(_zone(time_zone)).replace(tzinfo=None)
    return source_value, target_value


def _cutoff_family(column: Column) -> Family:
    family = column.type.family
    if family in (Family.NUMBER, Family.FLOAT):
        return Family.NUMBER
    if family in (Family.DATE, Family.TIMESTAMP):
        return family
    if family is Family.TEXT:
        return Family.TIMESTAMP
    raise ConfigError(
        f"The cut-off column {column.name} is {column.type.native}. Use a date, date-time or number column."
    )


def _number_cutoff(cutoff: CutoffSpec, column: Column) -> Decimal:
    if isinstance(cutoff.at, Decimal | int | float):
        return Decimal(str(cutoff.at))
    given = "a lag" if cutoff.lag is not None else "a date"
    raise ConfigError(f"The cut-off column {column.name} is a number, so {given} can't be used. Set cutoff.at to one.")


def _moment(cutoff: CutoffSpec, source: Column, now: datetime | None, time_zone: str) -> datetime:
    """The cut-off in the zone of the source's clock readings: `time_zone` when one is set, else the server's own."""
    at = cutoff.at
    if now is None or isinstance(at, Decimal | int | float):
        raise ConfigError(f"The cut-off column {source.name} holds dates, so cutoff.at must be a date or date-time.")
    zone = now.tzinfo if time_zone.upper() == "UTC" else _zone(time_zone)
    if cutoff.lag is not None:
        return (now - cutoff.lag).astimezone(zone)
    if isinstance(at, datetime):
        return at.astimezone(_zone(time_zone)) if at.utcoffset() is not None else at.replace(tzinfo=zone)
    assert at is not None
    return datetime(at.year, at.month, at.day, tzinfo=zone)


def _zone(name: str) -> tzinfo:
    if name.upper() == "UTC":
        return UTC
    try:
        return ZoneInfo(name)
    except (ZoneInfoNotFoundError, ValueError):
        raise ConfigError(
            f"The time zone {name} can't be found. Check the name; on Windows also install the tzdata package."
        ) from None


def _now() -> datetime:
    return datetime.now(UTC)


def _say(text: str) -> None:
    with _print_lock:
        summary.safe_print(text)
