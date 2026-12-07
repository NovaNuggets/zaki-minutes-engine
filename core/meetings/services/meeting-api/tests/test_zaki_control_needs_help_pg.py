"""Real-Postgres conformance for ADR-0022 / L-0164 / OQ-115.

The offline lane drives the in-memory fakes; these tests run the PRODUCTION
``SqlAlchemyMeetingRepo`` (``withdraw_capture`` — the Hub's ``stop_capture`` store
call) and ``SqlAlchemyControlStore`` (``get_capture*`` — the read behind GET status
and every lifecycle feeder, where ``capture.state`` IS ``meetings.status`` via the
``meeting_state`` join) against a REAL Postgres. Gated on
``MEETING_API_TEST_DATABASE_URL`` like ``test_update_planned_meeting_pg.py``; skips
clean in the offline venv.

What is pinned here — each bullet names the mutant it kills:

- ``withdraw_capture`` on a PRE-ADMISSION row keeps the stage instead of writing
  ``stopping`` — kills the mutant "let stop_capture write stopping over joining and
  send it" (the row would then read as was-live to the reaper, the FSM rehydration,
  and the Hub's adjacency guard);
- the same stop, once the workload's confirmed death lands ``completed(stopped)``,
  reads back to the Hub as ``completed`` — never ``failed``/``join_denied``;
- ``meetings.status = needs_help`` reads back as ``needs_help`` — kills the mutant
  "put the GET alias back" (``_MEETING_STATE_ALIASES`` → ``awaiting_admission``);
- recovery of a ``completed(stopped)`` pre-admission row emits ``completed`` and
  NEVER ``active``/``failed`` — kills "let recovery replay through active" and
  "put the hub_state_for rewrite back" (which would strand the capture: every
  replayed step is adjacency-refused against the live ``completed`` read);
- ``reopen_meeting`` clears ``stop_requested`` — kills the mutant that drops the
  clear from the SQL adapter (a continued run's live lobby bot, quiet past
  ``stop_grace``, would be deleted by the sweep as if it had been stopped).
"""
from __future__ import annotations

import logging
import os
import secrets
from datetime import datetime, timezone

import httpx
import pytest

pytest.importorskip(
    "sqlalchemy",
    reason="the production adapters need SQLAlchemy; the offline gate venv lacks it by design",
)

pytestmark = pytest.mark.skipif(
    not os.getenv("MEETING_API_TEST_DATABASE_URL"),
    reason="real-Postgres conformance for ADR-0022; set MEETING_API_TEST_DATABASE_URL to run",
)

from sqlalchemy import delete, select, text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.orm.attributes import flag_modified

from meeting_api import create_app
from meeting_api.bot_spawn.adapters import SqlAlchemyMeetingRepo
from meeting_api.bot_spawn.fakes import FakeRuntimeClient
from meeting_api.bot_spawn.ports import DuplicateMeeting
from meeting_api.capture.service import withdraw_capture
from meeting_api.lifecycle import reconcile as reconcile_mod
from meeting_api.lifecycle.stop_router import InMemoryCommandPublisher
from meeting_api.sessions.models import Base, Meeting, MeetingSession
from meeting_api.zaki_control.adapters import SqlAlchemyControlStore
from meeting_api.zaki_control.callbacks import ControlCallbackDispatcher
from meeting_api.zaki_control.ports import Capture, Subject

from test_adr22_stop_backstop import LC, _HubCallbackRecorder, _post_lifecycle

TENANT = "tenant-pg"
USER = 4_242_424
NATIVE = "pg-native-adr22"


def _engine():
    return create_async_engine(os.environ["MEETING_API_TEST_DATABASE_URL"])


async def _schema(engine) -> None:
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    # The zaki_control_* tables are created by the store's own ensure_schema (DDL,
    # not ORM metadata).
    sf = async_sessionmaker(engine, expire_on_commit=False)
    await SqlAlchemyControlStore(sf).ensure_schema()


async def _seed_meeting(
    sf, *, status: str, data: dict | None = None, user_id: int = USER
) -> tuple[int, str]:
    tag = secrets.token_hex(4)
    async with sf() as db:
        m = Meeting(
            user_id=user_id, platform="google_meet",
            platform_specific_id=f"{NATIVE}-{tag}", status=status,
            bot_container_id=f"wl-{tag}",
            data=data or {},
        )
        db.add(m)
        await db.flush()
        db.add(MeetingSession(
            meeting_id=m.id, session_uid=f"sess-{m.id}-{tag}",
            session_start_time=datetime.now(timezone.utc),
        ))
        await db.commit()
        return m.id, f"{NATIVE}-{tag}"


async def _seed_capture(store: SqlAlchemyControlStore, meeting_id: int) -> Capture:
    capture = Capture(
        capture_id=f"cap-pg-{secrets.token_hex(4)}",
        subject=Subject(tenant_id=TENANT, user_id=str(USER)),
        operation_id=f"op-pg-{secrets.token_hex(4)}",
        reservation_id="reserve-pg",
        platform="google_meet",
        native_meeting_id=NATIVE,
        meeting_id=None,
        state="authorized",
    )
    await store.create_capture(capture)
    await store.bind_capture_meeting(capture_id=capture.capture_id, meeting_id=str(meeting_id))
    return capture


async def _meeting_row(sf, meeting_id: int) -> dict:
    async with sf() as db:
        m = (
            await db.execute(select(Meeting).where(Meeting.id == meeting_id))
        ).scalar_one()
        return {
            "id": m.id, "status": m.status, "data": dict(m.data or {}),
            "end_time": m.end_time,
        }


async def _age_meeting(sf, meeting_id: int) -> None:
    """Move ``updated_at`` to ~60 s ago so the production grace split sees the row."""
    async with sf() as db:
        res = await db.execute(
            text(
                "UPDATE meetings SET updated_at = (now() at time zone 'utc') "
                "- interval '60 seconds' WHERE id = :meeting_id"
            ),
            {"meeting_id": meeting_id},
        )
        assert res.rowcount == 1
        await db.commit()


async def _set_terminal(sf, meeting_id: int, *, stage: str) -> dict:
    """Land the person's pre-admission stop the way the FSM does: ``completed`` +
    ``completion_reason=stopped`` + the stage kept in ``failure_stage``."""
    async with sf() as db:
        m = (
            await db.execute(select(Meeting).where(Meeting.id == meeting_id))
        ).scalar_one()
        data = dict(m.data or {})
        data.update({
            "completion_reason": "stopped",
            "failure_stage": stage,
            "stop_requested": True,
        })
        m.status = "completed"
        m.data = data
        flag_modified(m, "data")
        m.end_time = datetime.now(timezone.utc).replace(tzinfo=None)
        await db.commit()
        return {"id": m.id, "status": m.status, "data": data, "end_time": m.end_time}


async def _cleanup(engine, meeting_ids) -> None:
    """Drop only the rows this file inserted (meetings + sessions + the bound
    control captures and their outbox events)."""
    if not meeting_ids:
        return
    from sqlalchemy import text

    sf = async_sessionmaker(engine, expire_on_commit=False)
    async with sf() as db:
        rows = (
            await db.execute(
                text(
                    "SELECT capture_id FROM zaki_control_captures WHERE meeting_id = ANY(:ids)"
                ),
                {"ids": list(meeting_ids)},
            )
        ).scalars().all()
        if rows:
            await db.execute(
                text("DELETE FROM zaki_control_callback_outbox WHERE capture_id = ANY(:cids)"),
                {"cids": list(rows)},
            )
            await db.execute(
                text("DELETE FROM zaki_control_captures WHERE capture_id = ANY(:cids)"),
                {"cids": list(rows)},
            )
        await db.execute(
            delete(MeetingSession).where(MeetingSession.meeting_id.in_(meeting_ids))
        )
        await db.execute(delete(Meeting).where(Meeting.id.in_(meeting_ids)))
        await db.commit()


def _dispatcher(store: SqlAlchemyControlStore) -> ControlCallbackDispatcher:
    return ControlCallbackDispatcher(
        store,
        callback_url="https://hub.example/api/minutes/callback/v1",
        hmac_key="hub-callback-hmac-key-0123456789abcdef",
    )


def _status_states(events) -> list[str]:
    return [
        e.body["data"]["state"] for e in events
        if e.body.get("event_type") == "minutes.capture.status"
    ]


async def test_pg_stop_capture_keeps_pre_admission_stage_and_hub_sees_completed():
    """Invariant 1 on the Postgres store: ``stop_capture`` must not write ``stopping``
    over ``joining``, and the settled row must read to the Hub as ``completed``."""
    engine = _engine()
    seeded: list[int] = []
    try:
        await _schema(engine)
        sf = async_sessionmaker(engine, expire_on_commit=False)
        store = SqlAlchemyControlStore(sf)
        repo = SqlAlchemyMeetingRepo(sf)
        capture_data = {"tenant_id": TENANT, "state": "authorized"}
        meeting_id, native = await _seed_meeting(
            sf, status="joining", data={"zaki_capture": capture_data}
        )
        seeded.append(meeting_id)
        capture = await _seed_capture(store, meeting_id)

        receipt = await withdraw_capture(
            repo, InMemoryCommandPublisher(),
            tenant_id=TENANT, user_id=USER, platform="google_meet",
            native_meeting_id=native,
            runtime=FakeRuntimeClient(),
        )
        assert receipt["state"] == "withdrawn"

        row = await _meeting_row(sf, meeting_id)
        # Kills "stop_capture writes stopping over joining": the stage survives.
        assert row["status"] == "joining", row["status"]
        assert row["data"].get("stop_requested") is True
        assert row["data"]["zaki_capture"]["state"] == "withdrawn"

        # The workload's confirmed death lands the person's stop.
        terminal = await _set_terminal(sf, meeting_id, stage="joining")

        # The read the Hub's GET status and every feeder share: `meetings.status` IS
        # the live capture state — `completed`, under its own name.
        read = await store.get_capture_for_meeting(str(meeting_id))
        assert read is not None and read.state == "completed", read

        # And the lifecycle feeder tells the Hub `completed` — no failed/join_denied.
        dispatcher = _dispatcher(store)
        await dispatcher.record_lifecycle(terminal, state="completed")
        events = await store.pending_callbacks(limit=20)
        states = _status_states(events)
        assert "completed" in states, states
        assert "failed" not in states, states
        assert not any(
            e.body["data"].get("failure_code") == "join_denied" for e in events
        )
        assert capture.capture_id
    finally:
        await _cleanup(engine, seeded)
        await engine.dispose()


async def test_pg_get_status_reports_needs_help_under_its_own_name():
    """Invariant 3 on the Postgres store: a meeting at ``needs_help`` reads back as
    ``needs_help`` — the alias to ``awaiting_admission`` is gone."""
    engine = _engine()
    seeded: list[int] = []
    try:
        await _schema(engine)
        sf = async_sessionmaker(engine, expire_on_commit=False)
        store = SqlAlchemyControlStore(sf)
        meeting_id, _native = await _seed_meeting(sf, status="needs_help")
        seeded.append(meeting_id)
        await _seed_capture(store, meeting_id)

        read = await store.get_capture_for_meeting(str(meeting_id))
        assert read is not None
        # Kills "put the GET alias back": was "awaiting_admission".
        assert read.state == "needs_help", read.state
        assert read.failure_code is None
    finally:
        await _cleanup(engine, seeded)
        await engine.dispose()


async def test_pg_recovery_of_pre_admission_stop_never_reports_active():
    """Invariant 4 on the Postgres store: replaying a ``completed(stopped)`` row that
    stopped BEFORE admission emits ``completed`` — never ``active``, never ``failed``.
    With ``capture.state`` reading the live ``meetings.status`` (``completed``), every
    replayed predecessor is adjacency-refused; the terminal itself still lands."""
    engine = _engine()
    seeded: list[int] = []
    try:
        await _schema(engine)
        sf = async_sessionmaker(engine, expire_on_commit=False)
        store = SqlAlchemyControlStore(sf)
        meeting_id, _native = await _seed_meeting(sf, status="joining")
        seeded.append(meeting_id)
        await _seed_capture(store, meeting_id)
        terminal = await _set_terminal(sf, meeting_id, stage="awaiting_admission")

        dispatcher = _dispatcher(store)
        await dispatcher.reconcile_capture_lifecycle(terminal)

        events = await store.pending_callbacks(limit=20)
        states = _status_states(events)
        assert "completed" in states, states
        assert "active" not in states, states
        assert "failed" not in states, states
        read = await store.get_capture_for_meeting(str(meeting_id))
        assert read is not None and read.state == "completed"
    finally:
        await _cleanup(engine, seeded)
        await engine.dispose()


async def test_pg_late_active_write_cannot_revive_a_withdrawn_pre_admission_capture():
    """A withdrawal at ``joining`` followed by a LATE ``active`` write leaves the
    status at ``joining``. ``update_meeting_status`` suppresses non-terminal
    writes on a withdrawn capture and keeps the pre-admission stage — kills the
    mutant that writes ``stopping`` (or lets ``active`` land) over it."""
    engine = _engine()
    seeded: list[int] = []
    try:
        await _schema(engine)
        sf = async_sessionmaker(engine, expire_on_commit=False)
        repo = SqlAlchemyMeetingRepo(sf)
        capture_data = {"tenant_id": TENANT, "state": "authorized"}
        meeting_id, native = await _seed_meeting(
            sf, status="joining", data={"zaki_capture": capture_data}
        )
        seeded.append(meeting_id)
        await _seed_capture(SqlAlchemyControlStore(sf), meeting_id)

        receipt = await withdraw_capture(
            repo, InMemoryCommandPublisher(),
            tenant_id=TENANT, user_id=USER, platform="google_meet",
            native_meeting_id=native,
            runtime=FakeRuntimeClient(),
        )
        assert receipt["state"] == "withdrawn"
        assert (await _meeting_row(sf, meeting_id))["status"] == "joining"

        sids = await repo.list_sessions(meeting_id=meeting_id)
        assert sids
        # The bot's stale `active` report lands AFTER the stop was recorded.
        await repo.update_meeting_status(session_uid=sids[-1], status="active")

        row = await _meeting_row(sf, meeting_id)
        # Kills "the suppressed write does not keep the pre-admission stage":
        # was "stopping" (or "active") under the mutant.
        assert row["status"] == "joining", row["status"]
    finally:
        await _cleanup(engine, seeded)
        await engine.dispose()


async def test_pg_needs_help_counts_as_a_live_bot_for_delete_lookup_dedup_and_cap():
    """DELETE /bots at ``needs_help`` must FIND the meeting — and the same
    ``_LIVE_BOT_STATUSES`` set feeds the concurrency count and the spawn dedup.
    A ``needs_help`` row dropped from that set 404s the stop and frees a slot
    the live bot still holds (kills the mutant that removes it)."""
    engine = _engine()
    seeded: list[int] = []
    user_id = USER + 1  # dedicated user so the cap count is exactly this row
    try:
        await _schema(engine)
        sf = async_sessionmaker(engine, expire_on_commit=False)
        repo = SqlAlchemyMeetingRepo(sf)
        meeting_id, native = await _seed_meeting(
            sf, status="needs_help", user_id=user_id
        )
        seeded.append(meeting_id)

        # The lookup DELETE /bots runs first.
        found = await repo.find_active(user_id, "google_meet", native)
        assert found is not None and found["id"] == meeting_id, found

        # The concurrency cap counts it.
        assert await repo.count_active_bots(user_id=user_id) == 1

        # And the spawn dedup refuses a second bot for the same meeting.
        with pytest.raises(DuplicateMeeting):
            await repo.create_meeting_guarded(
                user_id=user_id, platform="google_meet",
                native_meeting_id=native, data={},
            )
    finally:
        await _cleanup(engine, seeded)
        await engine.dispose()


async def test_pg_continued_run_after_a_lobby_stop_does_not_inherit_stop_requested(
    monkeypatch,
):
    """q4 on the production SQL store: a meeting stopped at ``awaiting_admission``
    and then continued must not keep ``data.stop_requested`` into run 2 — the
    backstop would otherwise treat the live lobby bot as already-stopped and
    delete it after ``stop_grace``."""
    monkeypatch.setenv("ADMIN_TOKEN", "test-admin-token")
    engine = _engine()
    seeded: list[int] = []
    try:
        await _schema(engine)
        sf = async_sessionmaker(engine, expire_on_commit=False)
        repo = SqlAlchemyMeetingRepo(sf)
        runtime = FakeRuntimeClient()
        hub = _HubCallbackRecorder()
        app = create_app(
            meeting_repo=repo,
            runtime=runtime,
            command_publisher=InMemoryCommandPublisher(),
            zaki_control_callback=hub,
        )
        user_id = USER + 2  # dedicated user: the CI database is shared by the PG step
        headers = {"x-user-id": str(user_id)}
        native = f"{NATIVE}-continue-{secrets.token_hex(4)}"
        body = {"platform": "google_meet", "native_meeting_id": native}

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            r = await client.post("/bots", headers=headers, json=body)
            assert r.status_code == 201, r.text
            meeting_id = r.json()["id"]
            seeded.append(meeting_id)

            sids = await repo.list_sessions(meeting_id=meeting_id)
            first_session = sids[-1]
            first = await repo.find_latest(user_id, "google_meet", native)
            assert first and first["bot_container_id"]
            first_workload = first["bot_container_id"]

            for status in ("joining", "awaiting_admission"):
                landed = await client.post(
                    LC, json={"connection_id": first_session, "status": status}
                )
                assert landed.status_code == 200, landed.text
            stopped = await client.delete(
                f"/bots/google_meet/{native}", headers=headers
            )
            assert stopped.status_code == 200, stopped.text
            destroyed = await client.post(
                "/runtime/callback",
                json={"workloadId": first_workload, "state": "destroyed"},
            )
            assert destroyed.status_code == 200, destroyed.text

            row = await _meeting_row(sf, meeting_id)
            assert row["status"] == "completed"
            assert row["data"].get("completion_reason") == "stopped"
            hub_before = len(hub.calls)

            continued = await client.post(
                "/bots", headers=headers, json={**body, "continue_meeting": True}
            )
            assert continued.status_code == 201, continued.text
            assert continued.json()["id"] == meeting_id

            sids = await repo.list_sessions(meeting_id=meeting_id)
            second_session = sids[-1]
            second = await repo.find_latest(user_id, "google_meet", native)
            assert second and second["bot_container_id"]
            second_workload = second["bot_container_id"]
            assert second_session != first_session
            assert second_workload != first_workload

            for status in ("joining", "awaiting_admission"):
                landed = await client.post(
                    LC, json={"connection_id": second_session, "status": status}
                )
                assert landed.status_code == 200, landed.text
            row = await _meeting_row(sf, meeting_id)
            assert row["status"] == "awaiting_admission"

            await _age_meeting(sf, meeting_id)

            # The sweep lists every stale row in the database, so assert on this row only.
            await reconcile_mod.reconcile_stale_nonterminal_sweep(
                repo,
                runtime,
                _post_lifecycle(app),
                stop_grace=45.0,
                active_grace=300.0,
                log=logging.getLogger("test.zaki_control_needs_help_pg"),
            )

            row = await _meeting_row(sf, meeting_id)
            assert second_workload not in runtime.deleted, (
                "the sweep killed a live lobby bot nobody stopped"
            )
            assert row["status"] == "awaiting_admission"
            assert "stop_requested" not in row["data"]
            assert not any(
                mid == meeting_id and state in {"completed", "failed"}
                for mid, state in hub.calls[hub_before:]
            )
    finally:
        await _cleanup(engine, seeded)
        await engine.dispose()
