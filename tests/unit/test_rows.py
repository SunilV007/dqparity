import threading
from datetime import datetime, timedelta
from decimal import Decimal

import pytest
from fakes import FakeSide, float_text, pair

from dqparity.compare import decode
from dqparity.model import CheckSpec, Family, How, Status, Tolerance, Window
from dqparity.rows import check_rows

ID = pair("id", Family.NUMBER)
AMOUNT = pair("amount", Family.NUMBER, scale=2)
NAME = pair("name", Family.TEXT)
AT = pair("at", Family.TIMESTAMP)
PAIRS = [ID, AMOUNT, NAME, AT]
CUTOFF = datetime(2025, 1, 1)
LATER = datetime(2025, 6, 1)


def row(i, **changes):
    return {
        "id": i,
        "amount": Decimal(i or 0) + Decimal("0.25"),
        "name": f"Zo\u00eb number {i}",
        "at": datetime(2024, 1, 1) + timedelta(minutes=i or 0),
        **changes,
    }


def table(count=20):
    return [row(i) for i in range(1, count + 1)]


def check(source, target, *, keys=(ID,), pairs=PAIRS, cutoff=False, show_values=False, show_keys=True, **spec):
    source = source if isinstance(source, FakeSide) else FakeSide(source)
    target = target if isinstance(target, FakeSide) else FakeSide(target)
    window = Window()
    if cutoff:
        window = Window(source.dialect.before(AT.source, CUTOFF), target.dialect.before(AT.target, CUTOFF))
    counts = (len(source.data), len(target.data))
    return check_rows(
        CheckSpec("rows", **spec),
        source,
        target,
        pairs,
        keys,
        window,
        counts,
        show_values=show_values,
        show_keys=show_keys,
    )


def kinds(outcome):
    return sorted(mismatch.kind for mismatch in outcome.mismatches)


def test_identical_rows_pass():
    outcome = check(table(), table())
    assert outcome.result.status is Status.PASS
    assert outcome.result.message == "20 rows match in 4 columns"
    assert (outcome.different, outcome.in_flight, outcome.partial, outcome.mismatches) == (0, 0, False, [])
    assert outcome.result.source_sql.startswith("buckets")


def test_one_row():
    assert check(table(1), table(1)).result.message == "1 row matches in 4 columns"


def test_missing_row():
    outcome = check(table(), table()[1:])
    assert outcome.result.status is Status.FAIL
    assert outcome.result.message == "1 row differs: 1 missing in target"
    assert outcome.different == 1
    assert [(m.kind, m.keys, m.column) for m in outcome.mismatches] == [("missing_in_target", {"id": "1"}, None)]


def test_extra_row():
    outcome = check(table(), [*table(), row(99)])
    assert kinds(outcome) == ["extra_in_target"]
    assert outcome.mismatches[0].keys == {"id": "99"}


def test_duplicate_row():
    outcome = check(table(), [*table(), row(3)])
    assert outcome.result.message == "1 row differs: 1 duplicated in target"
    assert kinds(outcome) == ["duplicate_in_target"]


def test_missing_and_duplicate_with_equal_counts():
    target = table()
    target[2] = target[5]
    outcome = check(table(), target)
    assert outcome.result.status is Status.FAIL
    assert outcome.different == 2
    assert kinds(outcome) == ["duplicate_in_target", "missing_in_target"]


def test_message_names_each_kind_and_the_changed_columns():
    target = table()
    target[0] = target[1]
    target[5] = row(6, amount=Decimal("1000.00"))
    outcome = check(table(), target)
    assert outcome.result.message == (
        "3 rows differ: 1 missing in target, 1 duplicated in target, 1 changed (amount). "
        "amount: the 1 sampled row is 993.75 higher in target"
    )


def test_changed_amount():
    target = table()
    target[4]["amount"] += Decimal("0.01")
    outcome = check(table(), target, show_values=True)
    (found,) = outcome.mismatches
    assert (found.kind, found.column, found.keys) == ("different", "amount", {"id": "5"})
    assert (found.source_value, found.target_value) == ("5.25", "5.26")


@pytest.mark.parametrize(
    ("column", "change", "reason"),
    [
        ("name", lambda value: value[:3], "cut off after 3 characters"),
        ("name", lambda value: value.replace("\u00eb", "?"), "special characters lost"),
        ("at", lambda value: value + timedelta(hours=5, minutes=30), "shifted by +05:30"),
    ],
)
def test_planted_value_errors(column, change, reason):
    target = [{**r, column: change(r[column])} for r in table()]
    outcome = check(table(), target)
    assert outcome.result.status is Status.FAIL
    assert outcome.different == 20
    assert {(m.column, m.reason) for m in outcome.mismatches} == {(column, reason)}
    assert f"{column}: all 20 sampled rows" in outcome.result.message


def test_duplicated_keys_in_both():
    source = [*table(), row(3, name="other")]
    assert check(source, source).result.status is Status.PASS
    lost = check(source, table())
    assert (lost.different, kinds(lost)) == (1, ["missing_in_target"])
    doubled = check(source, [*source, row(3)])
    assert (doubled.different, kinds(doubled)) == (1, ["duplicate_in_target"])


def test_changed_row_under_a_duplicated_key():
    source = [*table(), row(3, name="other")]
    outcome = check(source, [*table(), row(3, name="changed")], show_values=True)
    assert [(m.column, m.source_value, m.target_value) for m in outcome.mismatches] == [("name", "other", "changed")]


def test_null_keys():
    source = [*table(), row(None), row(None, name="second")]
    assert check(source, source).result.status is Status.PASS
    outcome = check(source, [*table(), row(None), row(None, name="changed")])
    assert outcome.different == 1
    assert [(m.column, m.keys) for m in outcome.mismatches] == [("name", {"id": None})]


def test_no_keys():
    target = table()
    target[0]["amount"] += 1
    outcome = check(table(), target, keys=())
    assert outcome.different == 2
    assert kinds(outcome) == ["extra_in_target", "missing_in_target"]
    assert "add keys to see which columns changed" in outcome.result.message
    assert all(set(m.keys) == {"key_hash"} and len(m.keys["key_hash"]) == 16 for m in outcome.mismatches)


def test_no_keys_duplicate():
    assert kinds(check(table(), [*table(), row(1)], keys=())) == ["duplicate_in_target"]


def test_hidden_keys():
    outcome = check(table(), table()[1:], show_keys=False)
    assert list(outcome.mismatches[0].keys) == ["key_hash"]


def test_source_row_updated_after_the_cutoff_is_in_flight():
    source = table()
    source[0] = row(1, at=LATER, amount=Decimal(500))
    outcome = check(source, table(), cutoff=True)
    assert outcome.result.status is Status.PASS
    assert (outcome.different, outcome.in_flight) == (0, 1)
    assert outcome.result.message == (
        "No differences in 4 columns. 1 row was left out because of changes after the cut-off"
    )


def test_target_row_updated_after_the_cutoff_is_in_flight():
    target = table()
    target[0] = row(1, at=LATER)
    target[1] = row(2, at=LATER)
    outcome = check(table(), target, cutoff=True)
    assert (outcome.result.status, outcome.different, outcome.in_flight) == (Status.PASS, 0, 2)


def test_in_flight_rows_do_not_hide_other_differences():
    source = [row(1, at=LATER), *table()[1:]]
    outcome = check(source, table()[:-1], cutoff=True)
    assert (outcome.result.status, outcome.different, outcome.in_flight) == (Status.FAIL, 1, 1)


def test_one_in_flight_row_cannot_explain_a_duplicate():
    source = [row(1, at=LATER), *table()[1:]]
    outcome = check(source, [*table(), row(1)], cutoff=True)
    assert (outcome.different, outcome.in_flight) == (1, 1)


def test_one_in_flight_row_cannot_hide_the_other_null_keys():
    first, second, third = (row(None, name=name) for name in ("a", "b", "c"))
    source = [first, second, {**third, "at": LATER, "amount": Decimal(1)}]
    target = [first, third]  # the second row is missing
    outcome = check(source, target, cutoff=True)
    assert outcome.result.status is Status.FAIL
    assert outcome.different == 1


@pytest.mark.parametrize(("source", "target", "kind"), [([], table(3), "extra"), (table(3), [], "missing")])
def test_one_side_empty(source, target, kind):
    outcome = check(source, target)
    assert outcome.result.status is Status.FAIL
    assert outcome.result.message == f"3 rows differ: 3 {kind} in target"


def test_both_empty():
    outcome = check([], [])
    expected = (Status.WARN, "Both sides have 0 rows, so nothing was compared")
    assert (outcome.result.status, outcome.result.message) == expected


def test_bucket_count_follows_the_larger_side():
    source = FakeSide(table(2500))
    check(source, table(10))
    assert source.asked[0].buckets == 3


def test_partial_result():
    target = [{**r, "amount": r["amount"] + 1} for r in table(5000)]
    source = FakeSide(table(5000))
    outcome = check(source, target, max_rows=1500, sample=2)
    assert outcome.partial
    assert 0 < outcome.different <= 1500
    assert outcome.result.status is Status.FAIL
    assert outcome.result.message.startswith(f"At least {outcome.different:,} rows differ")
    assert "of 5 differing groups of rows were read; raise max_rows" in outcome.result.message
    assert len(source.asked[1].chosen) == 1


def test_at_least_one_bucket_is_read():
    outcome = check(table(), table()[1:], max_rows=1)
    assert (outcome.partial, outcome.different) == (False, 1)


def test_partial_result_is_never_within_tolerance():
    target = [{**r, "amount": r["amount"] + 1} for r in table(5000)]
    outcome = check(table(5000), target, max_rows=1500, tolerance=Tolerance(absolute=Decimal(10000)))
    assert outcome.result.status is Status.ERROR
    assert "within the tolerance of 10000 so far" in outcome.result.message


def test_partial_result_with_nothing_found_is_not_a_pass():
    source = [row(i, at=LATER) if i % 2 else row(i) for i in range(1, 5001)]
    outcome = check(source, table(5000), cutoff=True, max_rows=1500)
    assert (outcome.partial, outcome.different) == (True, 0)
    assert outcome.result.status is Status.ERROR
    assert outcome.result.message.startswith("Couldn't tell whether the rows match")


def test_sample_is_spread_over_the_kinds():
    target = [*table(40)[10:], row(100), row(101), row(15), row(16)]
    for index in range(15, 20):
        target[index] = {**target[index], "name": "changed"}
    outcome = check(table(40), target, sample=4)
    assert outcome.different == 19
    assert kinds(outcome) == ["different", "duplicate_in_target", "extra_in_target", "missing_in_target"]


def test_sample_of_zero_still_counts():
    source = FakeSide(table())
    outcome = check(source, table()[1:], sample=0)
    assert (outcome.different, outcome.mismatches) == (1, [])
    assert [query.kind for query in source.asked] == ["buckets", "hashes"]


@pytest.mark.parametrize(
    ("tolerance", "status", "said"),
    [
        (Tolerance(absolute=Decimal(1)), Status.PASS, ", within the tolerance of 1"),
        (Tolerance(percent=Decimal(5)), Status.PASS, ", within the tolerance of 5%"),
        (Tolerance(percent=Decimal(4)), Status.FAIL, ""),
    ],
)
def test_tolerance(tolerance, status, said):
    outcome = check(table(), table()[1:], tolerance=tolerance)
    assert outcome.result.status is status
    assert outcome.result.message == f"1 row differs: 1 missing in target{said}"
    assert outcome.different == 1


def test_severity_warn():
    assert check(table(), table()[1:], severity=Status.WARN).result.status is Status.WARN


def test_data_that_moves_between_reads_warns():
    def catch_up(side, kind):
        if kind == "hashes":
            side.data = table()

    outcome = check(table(), FakeSide(table()[1:], before_query=catch_up))
    assert outcome.result.status is Status.WARN
    assert "changed between two reads" in outcome.result.message
    assert (outcome.different, outcome.in_flight) == (0, 0)


def test_rows_that_vanish_before_their_values_are_read_are_still_reported():
    def vanish(side, kind):
        if kind == "values":
            side.data = []

    source = FakeSide(table(), before_query=vanish)
    target = FakeSide([row(1, name="x"), *table()[1:]], before_query=vanish)
    outcome = check(source, target)
    assert outcome.result.status is Status.FAIL
    assert [(m.kind, m.reason, list(m.keys)) for m in outcome.mismatches] == [
        ("different", "changed while being read", ["key_hash"])
    ]


def test_both_sides_are_read_at_the_same_time():
    meet = threading.Barrier(2, timeout=5)

    def wait(side, kind):
        meet.wait()

    check(FakeSide(table(), before_query=wait), FakeSide(table()[1:], before_query=wait))


def test_upper_case_hashes_and_decimal_buckets():
    def driver(kind, found):
        if kind == "buckets":
            return (Decimal(found[0]), str(found[1]), Decimal(found[2]))
        if kind == "hashes":
            return (found[0].upper(), found[1].upper(), Decimal(found[2]))
        return (found[0].upper(), *found[1:])

    assert check(table(), FakeSide(table(), driver=driver)).result.status is Status.PASS
    outcome = check(table(), FakeSide(table()[1:], driver=driver))
    assert (outcome.different, outcome.mismatches[0].keys) == (1, {"id": "1"})


def test_a_checksum_returned_as_a_float_is_refused():
    def driver(kind, found):
        return (found[0], found[1], float(found[2]))

    with pytest.raises(TypeError):
        check(table(), FakeSide(table(), driver=driver))


def test_float_text_keeps_the_sign_with_the_mantissa():
    assert float_text(-8.0) == "3:-4503599627370496"
    assert float_text(0.125) == "-3:4503599627370496"
    assert decode("3:-4503599627370496", How(Family.FLOAT)) == -8.0


def test_an_eighth_that_became_minus_eight_is_different():
    ratio = pair("ratio", Family.FLOAT)
    outcome = check([{"id": 1, "ratio": 0.125}], [{"id": 1, "ratio": -8.0}], pairs=[ID, ratio], show_values=True)
    assert outcome.result.status is Status.FAIL
    assert [(m.source_value, m.target_value) for m in outcome.mismatches] == [("0.125", "-8.0")]


def test_text_that_cannot_be_read_as_a_number():
    outcome = check([row(1, amount=None)], [row(1, amount="Zelda")])
    (found,) = outcome.mismatches
    assert (found.reason, found.target_value) == ("can't be read as a number", "unreadable text, 5 characters")
    assert "amount: the 1 sampled row can't be read as a number" in outcome.result.message
    assert "Zelda" not in repr((outcome.result, outcome.mismatches))


def test_no_value_appears_anywhere_when_values_are_hidden():
    planted = {"amount": Decimal("918273.64"), "name": "Quillon Vantablack", "at": datetime(2023, 7, 19, 13, 47, 11)}
    source = [row(1, **planted), row(2, name="Prosper Nightshade"), row(3, amount=Decimal("-55511.77"))]
    target = [
        row(1, amount=Decimal("918273.60"), name="Quillon Vant", at=datetime(2023, 7, 19, 19, 17, 11)),
        row(2, name="PROSPER NIGHTSHADE"),
        row(3, amount=Decimal("55511.77")),
    ]
    outcome = check(source, target)
    assert outcome.different == 3
    text = repr((outcome.result, outcome.mismatches)).casefold()
    for secret in ("918273", "quillon", "vantablack", "prosper", "nightshade", "55511", "2023", "13:47", "19:17"):
        assert secret not in text


def test_columns_limit_the_rows_compared():
    target = [row(1, name="changed"), *table()[1:]]
    outcome = check(table(), target, columns=("amount",))
    assert outcome.result.message == "20 rows match in 2 columns"


@pytest.mark.parametrize(("columns", "pairs"), [(("amount", "nope"), PAIRS), (None, [])])
def test_columns_that_cannot_be_compared_are_an_error(columns, pairs):
    source = FakeSide(table())
    outcome = check(source, table(), keys=(), pairs=pairs, columns=columns)
    assert outcome.result.status is Status.ERROR
    assert source.asked == []


def test_renamed_columns():
    code = pair("cust_no", Family.NUMBER, target="customer_id")
    outcome = check([{"cust_no": 1}], [{"customer_id": 2}], keys=(code,), pairs=[code])
    assert kinds(outcome) == ["extra_in_target", "missing_in_target"]
    assert {m.keys["cust_no"] for m in outcome.mismatches} == {"1", "2"}


def test_null_and_empty_text_read_differently():
    outcome = check([row(1, name=None)], [row(1, name="")])
    (found,) = outcome.mismatches
    assert (found.source_value, found.target_value) == (None, "text, 0 characters")
    assert found.reason == "NULL in source, empty text in target"
    assert "name: the 1 sampled row is NULL in source, empty text in target" in outcome.result.message


@pytest.mark.parametrize("encoding", ["utf-16le", "utf-8"])
def test_numbers_that_arrive_as_text_or_decimals(encoding):
    def texts(kind, row):
        return row if kind == "values" else tuple(str(value) for value in row)

    def decimals(kind, row):
        return tuple(Decimal(value) if isinstance(value, int) else value for value in row)

    source, target = FakeSide(table(), driver=texts), FakeSide(table()[1:], driver=decimals)
    for side in (source, target):
        side.dialect = side.dialect.using(encoding)
    outcome = check(source, target)
    assert (outcome.different, kinds(outcome)) == (1, ["missing_in_target"])
    assert {query.encoding for query in source.asked} == {encoding}
