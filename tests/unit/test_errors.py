import pytest

from dqparity.errors import ConfigError, describe, engine_message, mask_values, pipeline_message

ODBC = "[Microsoft][ODBC Driver 18 for SQL Server][SQL Server]"


class ProgrammingError(Exception):
    """Shaped like pyodbc's: the SQLSTATE and then the message."""


class SparkError(Exception):
    """Shaped like pyspark's: no args, the message only in str()."""

    def __init__(self, text):
        super().__init__()
        self.text = text

    def __str__(self):
        return self.text


class Py4JJavaError(Exception):
    def __init__(self, text):
        super().__init__("An error occurred while calling o1.load.\n", object())
        self.text = text

    def __str__(self):
        return self.text


def odbc(state, message, call="SQLExecDirectW"):
    return ProgrammingError(state, f"[{state}] {ODBC}{message} ({call})")


@pytest.mark.parametrize(
    ("state", "message", "expected"),
    [
        (
            "22018",
            "Conversion failed when converting the nvarchar value 'Jane' to data type int. (245)",
            "Conversion failed when converting the nvarchar value '...' to data type int. (245)",
        ),
        ("42000", "Error converting data type varchar to numeric. (8114)", None),
        (
            "22003",
            "Arithmetic overflow error for data type tinyint, value = 300. (220)",
            "Arithmetic overflow error for data type tinyint, value = #. (220)",
        ),
        ("42S22", "Invalid column name 'value'. (207)", None),
        ("42S02", "Invalid object name 'dbo.cast_2024'. (208)", None),
        ("28000", "Login failed for user 'reader'. (18456)", None),
    ],
)
def test_sql_server_messages(state, message, expected):
    error = odbc(state, message)
    assert engine_message(error) == message
    assert describe(error) == f"ProgrammingError: {expected or message}"


def test_several_odbc_diagnostics():
    error = ProgrammingError(
        "22018",
        f"[22018] {ODBC}Conversion failed for value 'x'. (245) (SQLExecDirectW); "
        f"[01000] {ODBC}The statement has been terminated. (3621)",
    )
    assert engine_message(error) == (
        "Conversion failed for value 'x'. (245); The statement has been terminated. (3621)"
    )


@pytest.mark.parametrize(
    ("message", "secrets"),
    [
        (
            '[CAST_INVALID_INPUT] The value \'12a-secret\' of the type "STRING" cannot be cast to "BIGINT" because it '
            "is malformed. Correct the value as per the syntax, or change its target type. SQLSTATE: 22018",
            ["12a", "secret"],
        ),
        (
            "[NUMERIC_VALUE_OUT_OF_RANGE.WITH_SUGGESTION]  918273.645 cannot be represented as Decimal(5, 2). "
            'If necessary set "spark.sql.ansi.enabled" to "false". SQLSTATE: 22003',
            ["918273", "645"],
        ),
    ],
)
def test_spark_messages_about_values(message, secrets):
    text = describe(SparkError(message))
    assert text.startswith("SparkError: [")
    for secret in secrets:
        assert secret not in text


@pytest.mark.parametrize(
    "message",
    [
        "[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column, variable, or function parameter with name `value` cannot be "
        "resolved. Did you mean one of the following? [`amount`]. SQLSTATE: 42703",
        "[TABLE_OR_VIEW_NOT_FOUND] The table or view `dq`.`conversion` cannot be found. SQLSTATE: 42P01",
        "[PARSE_SYNTAX_ERROR] Syntax error at or near 'x'. SQLSTATE: 42601",
    ],
)
def test_spark_messages_about_names_stay_whole(message):
    assert describe(SparkError(message)) == f"SparkError: {message}"


@pytest.mark.parametrize(
    "tail",
    [
        "; line 1 pos 7;\n'Project ['value]\n+- OneRowRelation",
        "\n== SQL (line 1, position 8) ==\nSELECT 'secret'\n^^^",
        "\n\nJVM stacktrace:\norg.apache.spark.sql.AnalysisException",
    ],
)
def test_spark_plans_and_traces_are_dropped(tail):
    message = "[UNRESOLVED_COLUMN] `a` cannot be resolved."
    assert engine_message(SparkError(message + tail)).startswith(message)
    assert "Project" not in engine_message(SparkError(message + tail))
    assert "secret" not in engine_message(SparkError(message + tail))


def test_java_error_through_py4j():
    error = Py4JJavaError(
        "An error occurred while calling o1.load.\n: com.microsoft.sqlserver.jdbc.SQLServerException: "
        "Invalid column name 'x'.\n\tat com.microsoft.sqlserver.jdbc.SQLServerException.makeFromDatabaseError(a)\n"
        "Caused by: java.lang.Thing"
    )
    assert engine_message(error) == "Invalid column name 'x'."
    assert describe(error) == "Py4JJavaError: Invalid column name 'x'."


@pytest.mark.parametrize(
    "value",
    ["O'Brien Zed", "Jane\nO'Brien", 'say "Zed" `Jane` Brien', "Jane\r\n\tBrien'", "'" + "Zed " * 200 + "Brien"],
)
@pytest.mark.parametrize("closing", ["' to data type int. (245)", ""])
def test_values_holding_quotes_and_line_breaks(value, closing):
    text = describe(odbc("22018", f"Conversion failed when converting the nvarchar value '{value}{closing}"))
    for secret in ("Jane", "Brien", "Zed"):
        assert secret not in text


def test_a_long_message_is_cut_and_never_ends_inside_a_value():
    error = odbc("22018", "Conversion failed for value 'a'Brien " + "x" * 600 + "' here")
    assert len(engine_message(error)) == 500
    assert "Brien" not in describe(error)


def test_an_apostrophe_is_not_the_start_of_a_value():
    assert mask_values("Can't convert value 'abc") == "Can't convert value '...'"


@pytest.mark.parametrize(
    "message",
    [
        "could not convert string to float: 'Zed'",
        "invalid literal for int() with base 10: 'Zed'",
        "Input string was not in a correct format: 'Zed'",
        "Text 'Zed' could not be parsed",
        'Unparseable date: "Zed"',
        "String or binary data would be truncated: 'Zed'",
        "Arithmetic overflow near `Zed`",
        "Binary value 0x5A6564 is too long",
    ],
)
def test_every_kind_of_value_message_is_masked(message):
    text = mask_values(message)
    assert "Zed" not in text and "5A6564" not in text


def test_our_own_errors_and_empty_ones():
    assert describe(ConfigError("The value 'x' is wrong.")) == "The value 'x' is wrong."
    assert describe(KeyError()) == "KeyError"


STAGE = (
    "An error occurred while calling o1.collectToPython.\n: org.apache.spark.SparkException: Job aborted due to stage "
    "failure: Task 0 in stage 135.0 failed 4 times, most recent failure: Lost task 0.3 in stage 135.0 (TID 686) "
    "(vm-1 executor 1): "
)


def test_fabrics_native_engine_report_is_cut_to_the_reason():
    error = Py4JJavaError(
        STAGE + "org.apache.gluten.exception.GlutenException: org.apache.gluten.exception.GlutenException: "
        "Exception: VeloxRuntimeError\nError Source: RUNTIME\nError Code: UNSUPPORTED_INPUT_UNCATCHABLE\n"
        "Reason: Unable to convert timezone 'America/New_York' past 2037-11-01 06:00:00\nRetriable: False\n"
        "DisplayReason: x\nStack trace:\n# 0 y\n\tat org.apache.gluten.Thing"
    )
    assert engine_message(error) == "Unable to convert timezone 'America/New_York' past 2037-11-01 06:00:00"


def test_a_stage_failure_keeps_only_what_failed():
    error = Py4JJavaError(
        STAGE + "org.apache.spark.SparkArithmeticException: [DIVIDE_BY_ZERO] Division by zero.\n\tat org.x.Y"
    )
    assert engine_message(error) == "[DIVIDE_BY_ZERO] Division by zero."


def test_a_stage_failure_without_a_task_stays_whole():
    message = "Job aborted due to stage failure: Task serialization failed"
    assert engine_message(SparkError(message)) == message


@pytest.mark.parametrize("zone", ["timezone", "time zone"])
def test_a_time_zone_that_cannot_be_converted_stays_readable(zone):
    message = f"Unable to convert {zone} 'America/New_York' past 2037-11-01 06:00:00"
    assert mask_values(message) == message
    assert mask_values(f"{message} for value 'Zed'") != f"{message} for value 'Zed'"
    assert "Zed" not in mask_values("Unable to convert 'Zed' in time zone UTC")


@pytest.mark.parametrize(
    ("message", "expected"),
    [
        ('invalid input syntax for type numeric: "Zed 12"', "invalid input syntax for type numeric: '...'"),
        ('invalid input syntax for type uuid: "Zed"', "invalid input syntax for type uuid: '...'"),
        ("Duplicate entry 'O'Zed' for key 't.email'", "Duplicate entry '...' for key 't.email'"),
        ("Duplicate entry 'Zed-12' for key 'value_uq'", "Duplicate entry '...' for key 'value_uq'"),
        ("Duplicate entry 'Zed for ke...", "Duplicate entry '..."),
        ("Key (email)=(zed@b.c) already exists.", "Key (email)=(...) already exists."),
        (
            'Key (a, b)=(1, Zed (x)) is not present in table "users".',
            'Key (a, b)=(...) is not present in table "users".',
        ),
        ("Key (email)=(Zed 12...", "Key (email)=(..."),
        ("Failing row contains (1, Zed, null).", "Failing row contains (...)."),
        ("The duplicate key value is (Zed, 12).", "The duplicate key value is (...)."),
        ("Invalid utf8mb4 character string: 'E92041'", "Invalid utf8mb4 character string: '...'"),
        ('invalid byte sequence for encoding "UTF8": 0xe9 0x20', "invalid byte sequence for encoding '...': # #"),
        ("XPATH syntax error: 'Zed'", "XPATH syntax error: '...'"),
        ("date too large (after year 10K): 'Zed'", "date too large (after year #K): '...'"),
        ("timestamp too small (before year 1): 'Zed'", "timestamp too small (before year #): '...'"),
    ],
)
def test_values_quoted_by_postgresql_and_mysql(message, expected):
    assert mask_values(message) == expected


@pytest.mark.parametrize(
    "message",
    [
        'relation "sales.orders" does not exist',
        "Table 'd.t' doesn't exist",
        "Access denied for user 'U'@'H'",
        "Unknown column 'x' in 'field list'",
        "permission denied for table orders",
        'password authentication failed for user "U"',
    ],
)
def test_messages_about_names_of_other_engines_stay_whole(message):
    assert mask_values(message) == message


def test_psycopg_messages_leave_out_details_and_the_query():
    class Diag:
        message_primary = 'invalid input syntax for type integer: "Zed"'

    class DataError(Exception):
        diag = Diag()

    error = DataError(f"{Diag.message_primary}\nLINE 1: SELECT 'Zed'::int\nDETAIL: Zed")
    assert engine_message(error) == Diag.message_primary
    assert describe(error) == "DataError: invalid input syntax for type integer: '...'"


def test_psycopg_errors_of_its_own_keep_their_text():
    class Diag:
        message_primary = None

    class OperationalError(Exception):
        diag = Diag()

    assert engine_message(OperationalError("connection is closed")) == "connection is closed"


PIPELINE = (
    "Failure happened on 'Source' side. ErrorCode=UserErrorWriteFailedFileOperation,'Type=Microsoft.DataTransfer."
    "Common.Shared.HybridDeliveryException,Message=The file operation is failed, upload file failed at path: "
    "'<ids>/Files/x.json'.,Source=Microsoft.DataTransfer.Common,''Type=Microsoft.Data.SqlClient.SqlException,"
    "Message={},Source=Framework Microsoft SqlClient Data Provider,'"
)


@pytest.mark.parametrize(
    "message",
    [
        "Conversion failed when converting the varchar value 'abc' to data type int.",
        "Conversion failed when converting the varchar value 'Message=abc,Source=' to data type int.",
        "Invalid object name 'dbo.x'.",
    ],
)
def test_the_databases_words_in_a_pipeline_failure(message):
    assert pipeline_message(PIPELINE.format(message)) == message


def test_a_cut_pipeline_failure_keeps_what_there_is():
    text = PIPELINE.format("Conversion failed for value 'abc")
    assert pipeline_message(text.partition(",Source=Framework")[0]) == "Conversion failed for value 'abc"


@pytest.mark.parametrize("text", ["Invalid column name 'x'.", "The pipeline was cancelled. Message=none", ""])
def test_other_texts_are_left_as_they_are(text):
    assert pipeline_message(text) == text
