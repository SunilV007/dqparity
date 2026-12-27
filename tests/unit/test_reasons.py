from datetime import date, datetime, time, timedelta
from decimal import Decimal

import pytest

from dqparity.model import ColumnType, Family, How
from dqparity.reasons import duration, reason, shown, summary

TEXT = How(Family.TEXT)
NUMBER = How(Family.NUMBER, scale=4)
FLOAT = How(Family.FLOAT)
MOMENT = How(Family.TIMESTAMP)


@pytest.mark.parametrize(
    ("source", "target", "expected"),
    [
        ("abc", None, "NULL in target"),
        ("", None, "empty text in source, NULL in target"),
        (None, "abc", "NULL in source"),
        (None, "", "NULL in source, empty text in target"),
        ("abc", "", "empty text in target"),
        ("", "abc", "empty text in source"),
        ("a b", "ab ", "spaces differ"),
        ("abc ", "abc", "spaces differ"),
        ("abcdefghijklmnopqrstuvwxyz", "abcdefghijklmnopqrst", "cut off after 20 characters"),
        ("ab", "a", "cut off after 1 character"),
        ("Hello", "HELLO", "letter case differs"),
        ("caf\u00e9", "cafe\u0301", "same letters, different Unicode form"),
        ("Z\u00fcrich", "Z?rich", "special characters lost"),
        ("\u65e5\u672c", "??", "special characters lost"),
        ("a\U0001f600b", "a??b", "special characters lost"),
        ("caf\u00e9 \u65e5", "caf\u00e9 \ufffd", "special characters lost"),
        ("why?", "what?", "differs"),
        ("abc", "xyz", "differs"),
    ],
)
def test_text_reasons(source, target, expected):
    assert reason(source, target, TEXT) == expected


@pytest.mark.parametrize(
    ("source", "target", "expected"),
    [
        ("12.3456", "12.3500", "rounded to 2 decimals"),
        ("12.6", "13", "rounded to 0 decimals"),
        ("2.45", "2.4", "rounded to 1 decimal"),
        ("5.5", "-5.5", "sign reversed"),
        ("100", "101", "1 higher in target"),
        ("1.20", "1.30", "0.10 higher in target"),
        ("5.25", "5.26", "0.01 higher in target"),
        ("2000", "750", "1,250 lower in target"),
        ("12.37", "12.3", "cut to 1 decimal"),
        ("7", "0", "0 in target"),
        ("0.4", "0", "0 in target"),
        ("0", "918273", "0 in source"),
        ("12345678901234567890123456789012.5678", "12345678901234567890123456789012.5700", "rounded to 2 decimals"),
    ],
)
def test_number_reasons(source, target, expected):
    assert reason(Decimal(source), Decimal(target), NUMBER) == expected


def test_float_reasons():
    assert reason(0.125, -0.125, FLOAT) == "sign reversed"
    assert reason(0.125, -8.0, FLOAT) == "8.125 lower in target"
    assert reason(0.0000303564, 0.0, FLOAT) == "0 in target"
    assert reason(float("nan"), 1.0, FLOAT) == "differs"
    assert reason(1e300, float("inf"), FLOAT) == "differs"


@pytest.mark.parametrize(
    ("source", "target", "expected"),
    [
        (datetime(2024, 3, 1, 10), datetime(2024, 3, 1, 15, 30), "shifted by +05:30"),
        (datetime(2024, 3, 1, 10), datetime(2024, 2, 29, 20), "shifted by -14:00"),
        (datetime(2024, 3, 1, 10, 5), datetime(2024, 3, 1), "time of day lost"),
        (datetime(2024, 3, 1, 10, 0, 0, 123456), datetime(2024, 3, 1, 10, 0, 0, 123000), "fractions of a second lost"),
        (datetime(2024, 3, 1, 10, 0, 0, 999999), datetime(2024, 3, 1, 10, 0, 1), "fractions of a second lost"),
        (datetime(2024, 3, 4, 10), datetime(2024, 3, 1, 10), "3 days earlier in target"),
        (datetime(2024, 3, 1, 10), datetime(2024, 3, 2, 10), "1 day later in target"),
        (datetime(2024, 3, 1), datetime(2024, 5, 21, 3, 7), "81 days 3 hours later in target"),
        (datetime(2024, 3, 1, 10), datetime(2024, 3, 1, 10, 7), "7 minutes later in target"),
        (datetime(2024, 3, 1, 10), datetime(2024, 3, 1, 10, 0, 2, 500000), "2.5 seconds later in target"),
        (date(2024, 3, 3), date(2024, 3, 1), "2 days earlier in target"),
        (time(10, 0, 0, 500000), time(10), "fractions of a second lost"),
        (time(10), time(11), "1 hour later in target"),
        (True, False, "differs"),
    ],
)
def test_other_reasons(source, target, expected):
    assert reason(source, target, MOMENT) == expected


def test_empty_text_against_a_value():
    assert reason(Decimal("5"), "", NUMBER) == "empty text in target"
    assert reason("", datetime(2026, 1, 2), MOMENT) == "empty text in source"
    assert shown("", NUMBER, show_values=False) == "unreadable text, 0 characters"


@pytest.mark.parametrize(
    ("family", "noun"),
    [
        (Family.NUMBER, "a number"),
        (Family.DATE, "a date"),
        (Family.TIMESTAMP, "a date and time"),
        (Family.BOOLEAN, "true or false"),
        (Family.TIME, "a time"),
    ],
)
def test_text_that_failed_to_convert(family, noun):
    assert reason(None, "Zelda", How(family)) == f"can't be read as {noun}"
    assert reason("Zelda", "", How(family)) == "empty text in target"
    assert reason(None, "", How(family)) == "NULL in source, empty text in target"
    assert reason("", None, How(family)) == "empty text in source, NULL in target"
    assert shown("Zelda", How(family), show_values=False) == "unreadable text, 5 characters"
    assert shown("Zelda", How(family), show_values=True) == "Zelda"


@pytest.mark.parametrize(
    ("value", "family", "expected"),
    [
        (None, Family.TEXT, None),
        ("secret words", Family.TEXT, "text, 12 characters"),
        ("x", Family.TEXT, "text, 1 character"),
        (b"\x01\x02", Family.BINARY, "binary, 2 bytes"),
        (Decimal("7.5"), Family.NUMBER, "number"),
        (date(2024, 1, 1), Family.DATE, "date"),
        (datetime(2024, 1, 1), Family.TIMESTAMP, "date and time"),
        (True, Family.BOOLEAN, "true or false"),
        ("abc-def", Family.GUID, "GUID"),
    ],
)
def test_masked_values_give_nothing_away(value, family, expected):
    assert shown(value, How(family), show_values=False) == expected


def test_summary_only_when_one_known_reason_covers_the_column():
    assert summary("at", ["shifted by +05:30"] * 100) == "at: all 100 sampled rows shifted by +05:30"
    assert summary("name", ["letter case differs"] * 2) == "name: all 2 sampled rows differ in letter case"
    assert summary("name", ["letter case differs"]) == "name: the 1 sampled row differs in letter case"
    assert summary("n", ["sign reversed"]) == "n: the 1 sampled row has the sign reversed"
    assert summary("name", ["differs", "differs"]) is None
    assert summary("name", ["spaces differ", "differs"]) is None
    assert summary("name", []) is None


@pytest.mark.parametrize(
    ("target", "scale", "expected"),
    [
        ("0.0000", 4, "rounded to 4 decimals"),
        ("12.3456", 4, "rounded to 4 decimals"),
        ("12.3400", 2, "rounded to 2 decimals"),
    ],
)
def test_the_target_columns_scale_names_the_rounding(target, scale, expected):
    source = "0.0000303564" if target == "0.0000" else "12.3449" if scale == 2 else "12.34561"
    target_type = ColumnType(Family.NUMBER, "decimal", scale=scale)
    how = How(Family.NUMBER, scale=10)
    assert reason(Decimal(source), Decimal(target), how, target_type) == expected


def test_dropped_digits_are_cut_to_the_target_scale():
    target_type = ColumnType(Family.NUMBER, "decimal(18,4)", scale=4)
    assert reason(Decimal("1.234567"), Decimal("1.234500"), NUMBER, target_type) == "cut to 4 decimals"
    assert reason(Decimal("1.23456"), Decimal("0"), NUMBER, target_type) == "0 in target"


@pytest.mark.parametrize(
    ("length", "expected"),
    [
        (timedelta(seconds=93_385_040, milliseconds=814), "1,080 days 20 hours"),
        (timedelta(days=1, minutes=5), "1 day 5 minutes"),
        (timedelta(seconds=-2.5), "2.5 seconds"),
        (timedelta(seconds=61), "1 minute 1 second"),
        (timedelta(microseconds=1), "0.000001 seconds"),
    ],
)
def test_duration_names_the_two_largest_units(length, expected):
    assert duration(length) == expected


def test_summaries_of_amounts_and_empty_values():
    higher = ["5.00 higher in target"] * 100
    assert summary("amount", higher) == "amount: all 100 sampled rows are 5.00 higher in target"
    both = ["NULL in source, empty text in target"] * 100
    assert summary("email", both) == "email: all 100 sampled rows are NULL in source, empty text in target"
    assert summary("n", ["0 in target"]) == "n: the 1 sampled row is 0 in target"


@pytest.mark.parametrize("boolean_side", ["source", "target"])
def test_a_boolean_stored_as_a_number_says_no_amount(boolean_side):
    flag, number = ColumnType(Family.BOOLEAN, "bit"), ColumnType(Family.NUMBER, "int")
    source, target = (flag, number) if boolean_side == "source" else (number, flag)
    for first, second in ((0, 1), (1, 0)):
        assert reason(Decimal(first), Decimal(second), How(Family.NUMBER), target, source) == "differs"
