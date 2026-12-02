"""
The step executor: one list of steps, run through a session or through the port.

A step added to a table's declaration later must run on both runners with no
other change, and the text each runner sends must be the text the migration
description holds.
"""

from __future__ import annotations

import dataclasses
from typing import Any, cast

import pytest

from taskiq_postgresql import migrations
from taskiq_postgresql.core.sql import Script
from taskiq_postgresql.core.sql.catalog import (
    Column,
    DeclaredStep,
    MigrationLockQuery,
    declared_step_script,
    declared_step_typed_script,
)
from taskiq_postgresql.core.stores import startup
from taskiq_postgresql.core.stores.declaration import TableDeclaration
from taskiq_postgresql.core.stores.schema import schema_store
from tests.helpers import build_component
from tests.unit.fake_port import FakeConnection, FakePort

KINDS = ["broker", "result_backend", "scheduler_source"]
Calls = list[tuple[str, tuple[Any, ...]]]


class RecordingSession:
    """What a driver lends a ``Session`` of: it records what it is sent."""

    def __init__(self) -> None:
        self.executed: Calls = []

    async def fetch_value(self, query: str, *values: Any) -> Any:
        """Fail: the executor reads nothing."""
        raise AssertionError("no query is expected")

    async def execute(self, query: str, *values: Any) -> Any:
        """Record the statement and its values."""
        self.executed.append((query, values))


def declaration_of(kind: str) -> tuple[TableDeclaration, migrations.TableSchema]:
    store = schema_store(build_component(kind, table_name="jobs"))
    return store.declaration, store.schema


def lock_of(declaration: TableDeclaration) -> tuple[str, tuple[str, ...]]:
    lock = MigrationLockQuery(declaration.table)
    return lock.make_query(), tuple(lock.params())


async def run_on_session(declaration: TableDeclaration) -> Calls:
    session = RecordingSession()
    runner = startup._SessionRunner(cast("startup.Session", session))
    await startup._run_steps(declaration, runner)
    return session.executed


async def run_on_port(declaration: TableDeclaration) -> Calls:
    connection = FakeConnection()
    runner = startup._PortRunner(FakePort(), cast("Any", connection))
    await startup._run_steps(declaration, runner)
    return connection.calls


def test_a_typed_step_script_has_the_text_of_the_step_script() -> None:
    checked = 0
    for kind in KINDS:
        declaration, _ = declaration_of(kind)
        for step in declaration.steps:
            script = declared_step_typed_script(declaration.table, step)

            assert isinstance(script, Script)
            assert script.text == declared_step_script(declaration.table, step)
            assert script.text
            checked += 1

    # The broker has step 2 and the result backend steps 2 and 3.
    assert checked == 3  # noqa: PLR2004


def test_a_step_that_declares_nothing_is_an_empty_script() -> None:
    declaration, _ = declaration_of("broker")

    assert declared_step_typed_script(declaration.table, DeclaredStep()) == Script("")


@pytest.mark.anyio
@pytest.mark.parametrize("kind", KINDS)
async def test_both_runners_send_the_lock_the_tables_and_every_step(kind: str) -> None:
    declaration, schema = declaration_of(kind)
    create, *indexes = schema.steps[0].statements
    expected = [
        lock_of(declaration),
        (create, ()),
        ("\n".join(f"{statement};" for statement in indexes), ()),
        *(
            ("\n".join(f"{statement};" for statement in step.statements), ())
            for step in schema.steps[1:]
        ),
    ]

    assert await run_on_session(declaration) == expected
    assert await run_on_port(declaration) == expected


@pytest.mark.anyio
@pytest.mark.parametrize("kind", KINDS)
async def test_a_step_added_to_the_declaration_runs_last_on_both_runners(
    kind: str,
) -> None:
    declaration, _ = declaration_of(kind)
    extra = DeclaredStep(added_columns=[Column("extra", "TEXT", nullable=True)])
    longer = dataclasses.replace(declaration, steps=[*declaration.steps, extra])

    before = await run_on_session(declaration)
    on_session = await run_on_session(longer)
    on_port = await run_on_port(longer)

    assert on_session == on_port
    assert on_session[:-1] == before
    assert on_session[-1] == (declared_step_script(declaration.table, extra), ())


@pytest.mark.anyio
@pytest.mark.parametrize("kind", KINDS)
async def test_a_step_that_declares_nothing_runs_nothing_on_either_runner(
    kind: str,
) -> None:
    declaration, _ = declaration_of(kind)
    padded = dataclasses.replace(
        declaration,
        steps=[*declaration.steps, DeclaredStep()],
    )

    assert await run_on_session(padded) == await run_on_session(declaration)
    assert await run_on_port(padded) == await run_on_port(declaration)
