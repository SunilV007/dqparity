import math
from datetime import date, datetime, time
from decimal import Decimal

import pytest

from dqparity.compare import choose, decode, display, normalise, pair_columns
from dqparity.model import Column, ColumnType, Family, Field, How, Metric


def kind(family, native=None, **options):
    return ColumnType(family, native or family.value, **options)


def columns(*names):
    return [Column(name, kind(Family.NUMBER, "int")) for name in names]


def matched(pairing):
    return {pair.source.name: pair.target.name for pair in pairing.pairs}


def test_rename_wins_over_an_exact_name():
    pairing = pair_columns(columns("a", "b"), columns("a", "b", "c"), rename={"A": "C"})
    assert matched(pairing) == {"a": "c", "b": "b"}
    assert [column.name for column in pairing.extra] == ["a"]


def test_rename_to_a_name_that_is_not_there_leaves_the_column_missing():
    pairing = pair_columns(columns("a"), columns("a"), rename={"a": "z"})
    assert [column.name for column in pairing.missing] == ["a"]
    assert [column.name for column in pairing.extra] == ["a"]


def test_exact_matches_are_taken_before_case_insensitive_ones():
    assert matched(pair_columns(columns("ID", "id"), columns("id", "Id"))) == {"ID": "Id", "id": "id"}


def test_exact_and_case_matches_are_taken_before_underscores():
    pairing = pair_columns(columns("unit price", "unit_price"), columns("Unit_Price"))
    assert matched(pairing) == {"unit_price": "Unit_Price"}
    assert [column.name for column in pairing.missing] == ["unit price"]


@pytest.mark.parametrize("character", list(" ,;{}()\n\t="))
def test_characters_delta_refuses_match_underscores(character):
    assert matched(pair_columns(columns(f"a{character}b"), columns("A_B"))) == {f"a{character}b": "A_B"}


def test_only_the_source_name_is_underscored():
    pairing = pair_columns(columns("a_b"), columns("a b"))
    assert not pairing.pairs


def test_other_characters_are_not_replaced():
    assert not pair_columns(columns("a-b"), columns("a_b")).pairs


def test_ignore_applies_to_either_name_and_ignores_case():
    pairing = pair_columns(
        columns("cust_no", "Loaded", "only_source"),
        columns("customer_id", "loaded", "only_target"),
        rename={"cust_no": "customer_id"},
        ignore={"CUSTOMER_ID", "loaded", "only_source", "Only_Target"},
    )
    assert (pairing.pairs, pairing.missing, pairing.extra, pairing.not_compared) == ((), (), (), ())


def test_pair_keeps_source_name_order_and_reasons():
    source = [Column("B", kind(Family.OTHER, "geography")), Column("A", kind(Family.NUMBER, "int"))]
    pairing = pair_columns(source, columns("a", "b"))
    assert [pair.name for pair in pairing.pairs] == ["A"]
    assert pairing.not_compared == (("B", "geography can't be compared"),)


NUMBER = kind(Family.NUMBER, "decimal", scale=2, whole_max=999)
TEXT = kind(Family.TEXT)


@pytest.mark.parametrize(
    ("source", "target", "expected"),
    [
        (NUMBER, kind(Family.NUMBER, scale=4), How(Family.NUMBER, scale=4)),
        (NUMBER, kind(Family.BOOLEAN), How(Family.NUMBER, scale=2)),
        (kind(Family.BOOLEAN), NUMBER, How(Family.NUMBER, scale=2)),
        (NUMBER, kind(Family.FLOAT), How(Family.NUMBER, scale=6)),
        (kind(Family.FLOAT), kind(Family.NUMBER, scale=9), How(Family.NUMBER, scale=9)),
        *[
            (kind(family), kind(family), How(family))
            for family in (Family.BOOLEAN, Family.FLOAT, Family.DATE, Family.GUID, Family.BINARY, Family.TIME)
        ],
        (kind(Family.DATE), kind(Family.TIMESTAMP), How(Family.TIMESTAMP)),
        (kind(Family.TIMESTAMP), kind(Family.DATE), How(Family.TIMESTAMP)),
        (kind(Family.TIMESTAMP), kind(Family.TIMESTAMP), How(Family.TIMESTAMP)),
        (kind(Family.TIME), kind(Family.TIMESTAMP), How(Family.TIME)),
        (kind(Family.TIME), TEXT, How(Family.TIME)),
        (TEXT, kind(Family.TIME), How(Family.TIME)),
        (TEXT, TEXT, How(Family.TEXT)),
        (kind(Family.TEXT, fixed=True), TEXT, How(Family.TEXT, trim=True)),
        (TEXT, kind(Family.TEXT, fixed=True), How(Family.TEXT, trim=True)),
        (kind(Family.GUID), TEXT, How(Family.GUID)),
        (TEXT, kind(Family.GUID), How(Family.GUID)),
        (TEXT, NUMBER, How(Family.NUMBER, scale=6)),
        (NUMBER, TEXT, How(Family.NUMBER, scale=6)),
        (TEXT, kind(Family.NUMBER, scale=9), How(Family.NUMBER, scale=9)),
        (TEXT, kind(Family.FLOAT), How(Family.FLOAT)),
        (kind(Family.FLOAT, six_digits=True), kind(Family.FLOAT), How(Family.FLOAT, six_digits=True)),
        (kind(Family.FLOAT), kind(Family.FLOAT, six_digits=True), How(Family.FLOAT, six_digits=True)),
        (kind(Family.FLOAT, six_digits=True), TEXT, How(Family.FLOAT, six_digits=True)),
        (kind(Family.FLOAT, six_digits=True), NUMBER, How(Family.NUMBER, scale=6)),
        (TEXT, kind(Family.BOOLEAN), How(Family.BOOLEAN)),
        (TEXT, kind(Family.DATE), How(Family.TIMESTAMP)),
        (kind(Family.DATE), TEXT, How(Family.TIMESTAMP)),
        (TEXT, kind(Family.TIMESTAMP), How(Family.TIMESTAMP)),
    ],
)
def test_choose(source, target, expected):
    assert choose(source, target) == expected


@pytest.mark.parametrize(
    ("source", "target", "reason"),
    [
        (kind(Family.OTHER, "geography"), TEXT, "geography can't be compared"),
        (TEXT, kind(Family.OTHER, "map<string,int>"), "map<string,int> can't be compared"),
        (kind(Family.OTHER, "xml2"), kind(Family.OTHER, "xml2"), "xml2 can't be compared"),
        (kind(Family.BINARY), kind(Family.TIME, "time(7)"), "binary and time(7) can't be compared"),
        (kind(Family.BINARY), TEXT, "binary and text can't be compared"),
        (kind(Family.DATE), NUMBER, "date and decimal can't be compared"),
    ],
)
def test_choose_gives_a_reason(source, target, reason):
    assert choose(source, target) == reason


@pytest.mark.parametrize(
    ("scale", "whole_max", "other_whole_max", "expected"),
    [(10, 10**30, 9, 7), (10, 9, 10**30, 7), (10, 10**27, None, 10), (6, 10**38, None, 0)],
)
def test_number_scale_makes_room_for_the_whole_part(scale, whole_max, other_whole_max, expected):
    source = kind(Family.NUMBER, scale=scale, whole_max=whole_max)
    target = kind(Family.NUMBER, whole_max=other_whole_max)
    assert choose(source, target).scale == expected


def test_number_stored_as_text_keeps_the_room_limit():
    assert choose(TEXT, kind(Family.NUMBER, whole_max=10**33)).scale == 4


INSTANT = kind(Family.TIMESTAMP, "timestamp", instant=True)
CLOCK = kind(Family.TIMESTAMP, "datetime2(7)")
OFFSET = kind(Family.TIMESTAMP, "datetimeoffset(7)", instant=True, utc_only=True)
MYSQL_TIMESTAMP = kind(Family.TIMESTAMP, "timestamp(6)", instant=True, utc_only=True)


@pytest.mark.parametrize("other", [CLOCK, kind(Family.DATE), TEXT])
def test_time_zone_is_set_when_an_instant_meets_a_clock_reading(other):
    for source, target in ((other, INSTANT), (INSTANT, other)):
        assert choose(source, target, "Europe/London") == How(Family.TIMESTAMP, time_zone="Europe/London")
        assert choose(source, target, "utc") == How(Family.TIMESTAMP)


@pytest.mark.parametrize("other", [CLOCK, kind(Family.DATE)])
def test_time_zone_is_set_when_text_meets_a_clock_reading(other):
    # The text may end in an offset, and then it has to be moved to the zone.
    for source, target in ((other, TEXT), (TEXT, other)):
        assert choose(source, target, "Europe/London") == How(Family.TIMESTAMP, time_zone="Europe/London")
        assert choose(source, target, "Etc/UTC") == How(Family.TIMESTAMP)


@pytest.mark.parametrize(
    ("source", "target"),
    [(INSTANT, INSTANT), (CLOCK, CLOCK), (CLOCK, kind(Family.DATE)), (OFFSET, INSTANT), (OFFSET, OFFSET)],
)
def test_time_zone_is_not_needed_between_like_readings(source, target):
    assert choose(source, target, "Europe/London") == How(Family.TIMESTAMP)


def test_time_zone_does_not_change_text_compared_as_text():
    assert choose(TEXT, TEXT, "Europe/London") == How(Family.TEXT)


def test_datetimeoffset_with_text_is_compared_in_utc():
    for source, target in ((OFFSET, TEXT), (TEXT, OFFSET)):
        assert choose(source, target, "Europe/London") == How(Family.TIMESTAMP, needs_offset=True)
        assert choose(source, target) == How(Family.TIMESTAMP)


@pytest.mark.parametrize("instant", [OFFSET, MYSQL_TIMESTAMP], ids=["datetimeoffset", "mysql timestamp"])
def test_time_zone_with_an_instant_read_only_in_utc_is_not_compared(instant):
    expected = (
        f"{instant.native} can only be read in UTC, so it can't be compared with a date-time without an offset in "
        "Europe/London. Leave time_zone out if that date-time is in UTC"
    )
    for source, target in ((instant, CLOCK), (kind(Family.DATE), instant)):
        assert choose(source, target, "Europe/London") == expected
        assert choose(source, target) == How(Family.TIMESTAMP)
    pairing = pair_columns([Column("at", instant)], [Column("at", CLOCK)], time_zone="Europe/London")
    assert pairing.not_compared == (("at", expected),)
    assert choose(instant, TEXT, "Europe/London") == How(Family.TIMESTAMP, needs_offset=True)


@pytest.mark.parametrize(
    ("family", "text", "value", "shown"),
    [
        (Family.NUMBER, "12.50", Decimal("12.50"), "12.50"),
        (Family.NUMBER, "0.0000000001", Decimal("1E-10"), "0.0000000001"),
        (Family.BOOLEAN, "1", True, "true"),
        (Family.BOOLEAN, "0", False, "false"),
        (Family.FLOAT, "0", 0.0, "0.0"),
        (Family.FLOAT, "Infinity", math.inf, "inf"),
        (Family.FLOAT, "-Infinity", -math.inf, "-inf"),
        (Family.DATE, "-1", date(1969, 12, 31), "1969-12-31"),
        (Family.TIMESTAMP, "1000001", datetime(1970, 1, 1, 0, 0, 1, 1), "1970-01-01 00:00:01.000001"),
        (Family.TIMESTAMP, "-62135596800000000", datetime(1, 1, 1), "0001-01-01 00:00:00"),
        (Family.TIME, "3723000004", time(1, 2, 3, 4), "01:02:03.000004"),
        (Family.TEXT, " a ", " a ", " a "),
        (Family.GUID, "ab-cd", "ab-cd", "ab-cd"),
        (Family.BINARY, "0AFF", b"\x0a\xff", "0x0AFF"),
    ],
)
def test_decode_and_display(family, text, value, shown):
    how = How(family)
    assert decode(text, how) == value
    assert display(decode(text, how), how) == shown


def test_nulls_and_nan():
    assert decode(None, How(Family.TEXT)) is None
    assert display(None, How(Family.TEXT)) is None
    assert math.isnan(decode("NaN", How(Family.FLOAT)))


@pytest.mark.parametrize(
    ("value", "text"),
    [
        (-8.0, "3:-4503599627370496"),
        (0.125, "-3:4503599627370496"),
        (-0.125, "-3:-4503599627370496"),
        (1.5, "0:6755399441055744"),
    ],
)
def test_float_text_keeps_the_sign_and_exponent_apart(value, text):
    assert decode(text, How(Family.FLOAT)) == value


def test_a_negative_number_and_its_mirror_exponent_have_different_texts():
    negative, small = "3:-4503599627370496", "-3:4503599627370496"
    assert negative != small
    assert (decode(negative, How(Family.FLOAT)), decode(small, How(Family.FLOAT))) == (-8.0, 0.125)


@pytest.mark.parametrize(
    "family",
    [Family.NUMBER, Family.FLOAT, Family.BOOLEAN, Family.DATE, Family.TIMESTAMP, Family.TIME, Family.BINARY],
)
def test_failed_conversions_give_back_the_original_text(family):
    how = How(family)
    for original in ("12,50", "?", ""):
        value = decode(f"?{original}", how)
        assert value == original and type(value) is str
        assert display(value, how) == original


@pytest.mark.parametrize("family", [Family.TEXT, Family.GUID])
def test_a_question_mark_is_data_in_text_and_guid(family):
    assert decode("?abc", How(family)) == "?abc"


@pytest.mark.parametrize(
    ("family", "text"),
    [
        (Family.DATE, "99999999"),
        (Family.DATE, "-99999999999"),
        (Family.TIMESTAMP, "999999999999999999"),
        (Family.TIME, "86400000000"),
        (Family.TIME, "-1"),
    ],
)
def test_values_python_cannot_hold_stay_as_text(family, text):
    how = How(family)
    assert decode(text, how) == text
    assert display(decode(text, how), how) == text
    assert display(int(text), how) == text


@pytest.mark.parametrize(
    ("family", "value", "shown"),
    [
        (Family.DATE, 1, "1970-01-02"),
        (Family.TIMESTAMP, 0, "1970-01-01 00:00:00"),
        (Family.TIME, 60_000_000, "00:01:00"),
        (Family.BOOLEAN, 5, "5"),
        (Family.NUMBER, 5, "5"),
    ],
)
def test_display_metric_values(family, value, shown):
    assert display(value, How(family)) == shown


@pytest.mark.parametrize(
    ("metric", "family", "raw", "expected"),
    [
        ("rows", None, Decimal(3), 3),
        ("nulls", Family.NUMBER, Decimal(2), 2),
        ("length", Family.TEXT, Decimal(9), 9),
        ("sum", Family.NUMBER, 10, Decimal(10)),
        ("min", Family.NUMBER, 0.1, Decimal("0.1")),
        ("sum", Family.FLOAT, Decimal("1.5"), 1.5),
        ("sum", Family.BOOLEAN, Decimal(4), 4),
        ("max", Family.DATE, Decimal(20000), 20000),
        ("max", Family.TIMESTAMP, 5, 5),
        ("sum", Family.NUMBER, None, None),
        # Every dialect but Spark's returns exact numbers as text, and drivers differ in what they make of them.
        ("sum", Family.NUMBER, "-0.000000000000000001", Decimal("-0.000000000000000001")),
        ("max", Family.NUMBER, "9" * 38, Decimal("9" * 38)),
        ("min", Family.NUMBER, "12.50", Decimal("12.50")),
        ("min", Family.NUMBER, Decimal("1E-18"), Decimal("0.000000000000000001")),
        ("sum", Family.FLOAT, "1.5", 1.5),
        ("rows", None, "3", 3),
    ],
)
def test_normalise(metric, family, raw, expected):
    field = None if family is None else Field(Column("c", kind(family)), How(family))
    result = normalise(raw, Metric(metric, field))
    assert result == expected
    assert type(result) is type(expected)


@pytest.mark.parametrize("scale", range(39))
def test_exact_numbers_read_the_same_as_text_and_as_decimals(scale):
    field = Field(Column("c", kind(Family.NUMBER)), How(Family.NUMBER, scale=scale))
    for number in (Decimal(0), Decimal((0, (1,), -scale)), Decimal((1, (9,) * 38, -scale))):
        for raw in (number, f"{number:f}"):
            assert str(normalise(raw, Metric("sum", field))) == str(number)
