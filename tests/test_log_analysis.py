"""Log analysis: errors outside the known patterns are extracted, routine lines of real logs are noise."""

from satisfice.server._log_analysis import analyze

AIRFLOW_FAILURE = """\
abc123
[2026-12-08T10:29:36.782+0000] {hook.py:208} WARNING - Data lineage tracking is disabled.
[2026-12-08T10:29:36.502+0000] {logging_mixin.py:190} WARNING - /x/standard_task_runner.py:70 DeprecationWarning: fork()
[2026-12-08T10:29:37.119+0000] {ingest.py:49} INFO - listing s3://bucket/source/2026-12-09/
[2026-12-08T10:29:37.199+0000] {taskinstance.py:3313} ERROR - Task failed with exception
Traceback (most recent call last):
  File "/opt/airflow/dags/ingest.py", line 82, in ingest
    cur.copy_expert(sql, buf)
           ^^^^^^^^^^^^^^^^^^
psycopg2.errors.InvalidTextRepresentation: invalid input syntax for type numeric: "N/A"
CONTEXT:  COPY t, line 1, column amount: "N/A"
[2026-12-08T10:29:37.294+0000] {abstractoperator.py:783} ERROR - Exception rendering Jinja template for task 'x'
Traceback (most recent call last):
  File "/x/variable.py", line 1, in get
    raise KeyError(f"Variable {key} does not exist")
KeyError: 'Variable template_fields does not exist'
[2026-12-08T10:29:37.502+0000] {standard_task_runner.py:124} ERROR - Failed to execute job 329 (invalid input: "N/A"
CONTEXT:  COPY t, line 1, column amount: "N/A"
; 192)
Traceback (most recent call last):
  File "/opt/airflow/dags/ingest.py", line 82, in ingest
    cur.copy_expert(sql, buf)
psycopg2.errors.InvalidTextRepresentation: invalid input syntax for type numeric: "N/A"
CONTEXT:  COPY t, line 1, column amount: "N/A"
[2026-12-08T10:29:37.533+0000] {local_task_job_runner.py:266} INFO - Task exited with return code 1
"""

DBT_FAILURE = """\
[2026-12-08T09:00:19.038+0000] {subprocess.py:90} INFO - \x1b[0m09:00:19  \x1b[31mFailure in test my_test (x)\x1b[0m
[2026-12-08T09:00:19.580+0000] {local.py:253} ERROR - \x1b[0m09:00:17  Running with dbt=1.9.11
\x1b[0m09:00:19  \x1b[31mFailure in test my_test (x)\x1b[0m
[2026-12-08T09:00:19.598+0000] {taskinstance.py:3313} ERROR - Task failed with exception
Traceback (most recent call last):
  File "/x/local.py", line 254, in handle_exception_subprocess
    raise AirflowException("dbt command failed.")
airflow.exceptions.AirflowException: dbt command failed. The command returned a non-zero exit code 1.
[2026-12-08T09:00:19.622+0000] {datahub_listener.py:285} INFO - Error rendering templates in DataHub listener. Oops.
"""


def test_the_actual_exception_of_a_failed_run_is_extracted_once() -> None:
    analysis = analyze(AIRFLOW_FAILURE)

    assert analysis.errors == (
        'psycopg2.errors.InvalidTextRepresentation: invalid input syntax for type numeric: "N/A"',
    )


def test_routine_lines_of_an_airflow_log_are_noise() -> None:
    analysis = analyze(AIRFLOW_FAILURE)

    assert analysis.noise == {
        "lineage_tracking_disabled": 1,
        "python_deprecation_warning": 1,
        "orchestrator_template_rendering": 1,
    }
    assert not any("template_fields" in error for error in analysis.errors)


def test_dbt_failures_and_the_wrapping_exception_are_extracted_without_the_dbt_dump() -> None:
    analysis = analyze(DBT_FAILURE)

    assert analysis.errors == (
        "Failure in test my_test (x)",
        "airflow.exceptions.AirflowException: dbt command failed. The command returned a non-zero exit code 1.",
    )
    assert analysis.noise["dbt_boilerplate"] == 1
    assert analysis.noise["orchestrator_template_rendering"] == 1


def test_errors_are_short_and_few() -> None:
    log = "\n".join(f"2026-01-01 00:00:0{i},000 ERROR Job: failure number {i} " + "x" * 400 for i in range(6))

    analysis = analyze(log)

    assert len(analysis.errors) == 3
    assert all(len(error) <= 200 for error in analysis.errors)


def test_a_clean_log_has_no_errors() -> None:
    assert analyze("2026-01-01 00:00:00,000 INFO  Job: wrote 10 rows").errors == ()


def test_a_warning_that_logs_a_traceback_is_not_an_error() -> None:
    log = (
        "[2026-12-08T09:00:01.660+0000] {logging_mixin.py:190} WARNING - Traceback (most recent call last):\n"
        '[2026-12-08T09:00:01.661+0000] {logging_mixin.py:190} WARNING -   File "/x.py", line 1, in f\n'
        "[2026-12-08T09:00:01.662+0000] {logging_mixin.py:190} WARNING - sqlalchemy.exc.InvalidRequestError: oops\n"
    )

    assert analyze(log).errors == ()


def test_a_log_with_thousands_of_errors_reports_the_first_distinct_ones() -> None:
    log = "\n".join(f"[2026-12-08T10:29:37.199+0000] {{x.py:1}} ERROR - failure {i} occurred" for i in range(20_000))

    analysis = analyze(log)

    assert analysis.lines == 20_000
    assert analysis.errors == ("failure 0 occurred", "failure 1 occurred", "failure 2 occurred")
