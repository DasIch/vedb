"""SQLAlchemy 2.0.59 pytest plugin for disposable reflection databases."""
import json
import os
from pathlib import Path

import psycopg
import pytest


cases = {}
errors = {}
by_exception = {}


def replay(target, cursor, error):
    # The pinned psycopg version retains the wire query even after an error.
    # Replay in a separate transaction. Uncommitted fixture DDL is invisible
    # here, so preserve both SQLSTATEs even when they differ.
    query = cursor._query
    with psycopg.connect(target, user="postgres", dbname="postgres", connect_timeout=5) as conn:
        conn.execute("select 1")
        result = conn.pgconn.exec_params(query.query, query.params or [],
                                         query.types, query.formats)
        state = result.error_field(psycopg.pq.DiagnosticField.SQLSTATE)
        conn.rollback()
    return dict(sql=query.query.decode(), types=query.types, state=error.sqlstate,
                formats=query.formats, params=[None if p is None else bytes(p).hex()
                                              for p in query.params or []],
                replay=state.decode() if state else result.status.name)


@pytest.hookimpl(tryfirst=True)
def pytest_sessionstart(session):
    # Delay imports until the upstream conftest has selected its source tree.
    from sqlalchemy import Engine, event
    from sqlalchemy.dialects.postgresql import provision
    from sqlalchemy.testing.provision import post_configure_engine, prepare_for_drop_tables

    if os.environ["REFLECTION_DB"] == "vedb":
        # The only operations in these two PostgreSQL provisioning hooks
        # are optional extension installation and a pre-drop warning query.
        post_configure_engine.for_db("postgresql")(post_configure_engine.call_original)
        prepare_for_drop_tables.for_db("postgresql")(prepare_for_drop_tables.call_original)

    @event.listens_for(Engine, "handle_error")
    def capture(context):
        error = context.original_exception
        if isinstance(error, psycopg.Error) and context.execution_context is not None:
            cursor = context.execution_context.cursor
            if cursor._query is not None:
                node = os.environ.get("PYTEST_CURRENT_TEST", "").rsplit(" (", 1)[0]
                failure = replay(os.environ["REFLECTION_DSN"], cursor, error)
                errors.setdefault(node, failure)
                by_exception[error] = failure


def pytest_runtest_makereport(item, call):
    # pytest reraises the same failed class fixture for each affected test.
    if call.excinfo:
        original = getattr(call.excinfo.value, "orig", None)
        if original in by_exception:
            errors.setdefault(item.nodeid, by_exception[original])


def pytest_runtest_logreport(report):
    if report.passed and report.when != "call":
        return
    if report.nodeid in cases and cases[report.nodeid]["status"] == "failed":
        return
    case = cases[report.nodeid] = dict(status=report.outcome, phase=report.when)
    if not report.passed:
        case["reason"] = report.longreprtext[-1800:]
        if failure := errors.get(report.nodeid):
            case["first_error"] = failure
            if failure["sql"].strip().upper().startswith(("CREATE ", "ALTER ", "DROP ")):
                case["category"] = "unsupported DDL"
            elif failure["state"] in ("42P01", "42703", "42883"):
                case["category"] = "missing catalog data"
            else:
                case["category"] = "query error"
        elif report.skipped:
            case["category"] = "skip"
        elif report.when != "call":
            case["category"] = "provisioning"
        else:
            case["category"] = "wrong result"


def pytest_sessionfinish(session, exitstatus):
    Path(os.environ["REFLECTION_REPORT"]).write_text(json.dumps(cases, indent=2))
