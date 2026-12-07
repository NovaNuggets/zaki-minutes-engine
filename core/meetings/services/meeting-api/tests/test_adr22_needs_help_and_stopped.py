"""ADR-0022 / L-0164 / OQ-115 — the engine tells the hub the truth about `needs_help`
and a person's stop before admission.

Five invariants, each RED on the pre-ADR-0022 head and GREEN here:

1. A person's stop before admission (at ``joining`` / ``awaiting_admission`` /
   ``needs_help``) ends with the Hub told ``completed`` — never ``failed`` /
   ``join_denied``, never ``active``, never an illegal ``stopping`` — on BOTH stop
   paths (DELETE /bots and the Hub's ``stop_capture`` → ``withdraw_capture``), and
   the meetings row stays ``completed(stopped)`` with the stage it reached.
2. ``completed`` before admission happens ONLY on the person's stop: a bot that
   dies during ``needs_help`` is pre-admission — it ends ``failed``, the same as
   the reaper and ``synthesize_terminal_for_dead_workload``.
3. The engine's GET status reports ``needs_help`` under its own name (no alias).
4. Recovery never tells the Hub ``active`` for a capture that never was active,
   and ``needs_help`` gets its own replay steps.
5. lifecycle.v1 gains ``joining → needs_help`` (the machine enforces it; the bot's
   ``contracts.ts`` mirror carries the same edge — see the bot suite).
"""
from __future__ import annotations

import asyncio
import json

import pytest
from fastapi.testclient import TestClient

from meeting_api import create_app
from meeting_api.bot_spawn.fakes import FakeRuntimeClient, InMemoryMeetingRepo
from meeting_api.capture import service as capture_service
from meeting_api.lifecycle.stop_router import InMemoryCommandPublisher
from meeting_api.lifecycle.machine import BotStatus, can_transition
from meeting_api.zaki_control.callbacks import ControlCallbackDispatcher
from meeting_api.zaki_control.fakes import InMemoryControlStore
from meeting_api.zaki_control.ports import Capture, Subject

ENDPOINT = "/bots/internal/callback/lifecycle"


def _seed(repo: InMemoryMeetingRepo, *, status: str, session_uid: str = "sess-uid",
          data: dict | None = None) -> dict:
    m = asyncio.run(repo.create_meeting(
        user_id=1, platform="google_meet", native_meeting_id="m1", data=data or {}
    ))
    asyncio.run(repo.create_session(meeting_id=m["id"], session_uid=session_uid))
    repo.set_status(m["id"], status)
    return m


def _capture(meeting_id, *, state: str = "requested") -> Capture:
    return Capture(
        capture_id="cap-1", subject=Subject(tenant_id="tenant-1", user_id="1"),
        operation_id="op-1", reservation_id="reserve-1", platform="google_meet",
        native_meeting_id="m1", meeting_id=str(meeting_id), state=state,
    )


def _dispatcher(store: InMemoryControlStore) -> ControlCallbackDispatcher:
    return ControlCallbackDispatcher(
        store,
        callback_url="https://hub.example/api/minutes/callback/v1",
        hmac_key="hub-callback-hmac-key-0123456789abcdef",
    )


def _emitted_states(store: InMemoryControlStore) -> list[str]:
    """The lifecycle states the Hub would be told, in outbox order."""
    return [
        event.body["data"]["state"]
        for event in store.callbacks.values()
        if event.body.get("event_type") == "minutes.capture.status"
    ]


# ── invariant 1, path A: DELETE /bots ─────────────────────────────────────────


@pytest.mark.parametrize("stage", ["joining", "awaiting_admission", "needs_help"])
def test_person_stop_before_admission_reaches_hub_as_completed_delete(stage):
    """DELETE /bots on a pre-admission bot: the meetings row lands ``completed(stopped)``
    with the stage kept, and the Hub is told ``completed`` — never ``failed`` /
    ``join_denied`` (the pre-ADR-0022 ``hub_state_for`` rewrite), never ``active``."""
    from meeting_api.lifecycle.reconcile import synthesize_terminal_for_dead_workload
    import logging

    repo = InMemoryMeetingRepo()
    m = _seed(repo, status=stage)
    repo._meetings[m["id"]]["bot_container_id"] = "wl-stop"
    client = TestClient(create_app(
        meeting_repo=repo, command_publisher=InMemoryCommandPublisher()
    ))

    r = client.delete("/bots/google_meet/m1", headers={"x-user-id": "1"})
    assert r.status_code == 200, r.text
    # The stage survives the stop — `stopping` is never written over a pre-admission row.
    assert repo._meetings[m["id"]]["status"] == stage

    async def _drive(body: dict):
        return client.post(ENDPOINT, json=body).status_code

    assert asyncio.run(synthesize_terminal_for_dead_workload(
        repo, "wl-stop", "destroyed", _drive, log=logging.getLogger("test.adr22")
    )) is True
    row = repo._meetings[m["id"]]
    assert row["status"] == "completed"
    assert row["data"].get("completion_reason") == "stopped"
    assert row["data"].get("stop_requested") is True

    store = InMemoryControlStore()
    capture = _capture(m["id"], state=stage)
    store.captures[capture.capture_id] = capture
    dispatcher = _dispatcher(store)
    asyncio.run(dispatcher.record_lifecycle(row, state="completed"))
    assert store.captures["cap-1"].state == "completed"
    assert store.captures["cap-1"].failure_code is None


# ── invariant 1, path B: the Hub's stop_capture → withdraw_capture ────────────


@pytest.mark.parametrize("stage", ["joining", "awaiting_admission", "needs_help"])
def test_person_stop_before_admission_reaches_hub_as_completed_stop_capture(stage):
    """``stop_capture`` (router → ``capture/service.withdraw_capture`` →
    ``repo.withdraw_capture``) must NOT write ``stopping`` over a pre-admission stage —
    that is the mutant that made every downstream reader conclude the bot had been live.
    The stage survives, the person's stop lands ``completed(stopped)``, Hub told
    ``completed``."""
    repo = InMemoryMeetingRepo()
    capture_data = {
        "tenant_id": "tenant-1", "state": "authorized",
        "grant_id_sha256": "g" * 64, "subject": {"tenant_id": "tenant-1", "user_id": "1"},
    }
    m = _seed(repo, status=stage, data={"zaki_capture": capture_data})
    repo._meetings[m["id"]]["bot_container_id"] = "wl-hub-stop"

    publisher = InMemoryCommandPublisher()
    runtime = FakeRuntimeClient()
    receipt = asyncio.run(capture_service.withdraw_capture(
        repo, publisher,
        tenant_id="tenant-1", user_id=1, platform="google_meet",
        native_meeting_id="m1", runtime=runtime,
    ))
    assert receipt["state"] == "withdrawn"
    row = repo._meetings[m["id"]]
    # The pre-admission stage is preserved — `stopping` would launder a never-admitted
    # bot into "was live" for the reaper, the FSM rehydration, and the Hub's adjacency.
    assert row["status"] == stage, f"withdraw_capture wrote {row['status']!r} over {stage}"
    assert row["data"].get("stop_requested") is True
    # A pre-admission workload is torn down directly — it has nothing to finalize.
    assert runtime.deleted == ["wl-hub-stop"]

    # The workload's confirmed death lands the person's stop: completed(stopped), stage kept.
    row["status"] = "completed"
    row["data"]["completion_reason"] = "stopped"
    row["data"]["failure_stage"] = stage if stage != "needs_help" else "awaiting_admission"

    store = InMemoryControlStore()
    capture = _capture(m["id"], state=stage)
    store.captures[capture.capture_id] = capture
    dispatcher = _dispatcher(store)
    asyncio.run(dispatcher.record_lifecycle(row, state="completed"))
    assert store.captures["cap-1"].state == "completed"
    assert store.captures["cap-1"].failure_code is None


# ── invariant 2: a bot that dies during needs_help is PRE-ADMISSION ────────────


def test_dead_workload_during_needs_help_fails_like_the_reaper():
    """``needs_help`` is still outside the door. A runtime-confirmed dead workload there
    ends ``failed`` — the same classification the reaper gives it — never
    ``completed(left_alone)`` (the pre-ADR-0022 was-active misread)."""
    from meeting_api.lifecycle.reconcile import synthesize_terminal_for_dead_workload
    import logging

    repo = InMemoryMeetingRepo()
    m = _seed(repo, status="needs_help")
    repo._meetings[m["id"]]["bot_container_id"] = "wl-help"
    client = TestClient(create_app(meeting_repo=repo))

    async def _drive(body: dict):
        return client.post(ENDPOINT, json=body).status_code

    assert asyncio.run(synthesize_terminal_for_dead_workload(
        repo, "wl-help", "destroyed", _drive, log=logging.getLogger("test.adr22")
    )) is True
    row = repo._meetings[m["id"]]
    assert row["status"] == "failed"
    assert row["data"].get("completion_reason") == "join_failure"
    # `needs_help` is a STATUS, not a FailureStage — the record carries the stage the
    # FSM derives for it (NEEDS_HELP → AWAITING_ADMISSION).
    assert row["data"].get("failure_stage") == "awaiting_admission"


# ── invariant 3: GET status reports needs_help under its own name ──────────────


def test_needs_help_is_a_first_class_lifecycle_state_on_the_read_path():
    """The send guard's allowed set and the meeting-state read both carry `needs_help`:
    a live escalation reaches the Hub as `needs_help`, not aliased to
    `awaiting_admission` and not dropped as unknown."""
    from meeting_api.zaki_control.adapters import _ALLOWED_STATES
    from meeting_api.zaki_control.callbacks import _LIFECYCLE_STATES

    assert "needs_help" in _ALLOWED_STATES
    assert "needs_help" in _LIFECYCLE_STATES

    # And the live feeder forwards it: awaiting_admission → needs_help is adjacency-legal.
    store = InMemoryControlStore()
    capture = _capture(7, state="awaiting_admission")
    store.captures[capture.capture_id] = capture
    dispatcher = _dispatcher(store)
    asyncio.run(dispatcher.record_lifecycle(
        {"id": 7, "status": "needs_help", "data": {}, "end_time": None},
        state="needs_help",
    ))
    assert store.captures["cap-1"].state == "needs_help"
    assert _emitted_states(store) == ["needs_help"]


# ── invariant 4: recovery never replays `active` for a never-active capture ────


@pytest.mark.parametrize(
    "stage,expected_path",
    [
        ("joining", ["joining", "completed"]),
        ("awaiting_admission", ["joining", "awaiting_admission", "completed"]),
        ("needs_help", ["joining", "awaiting_admission", "completed"]),
    ],
)
def test_recovery_of_a_pre_admission_stop_never_replays_active(stage, expected_path):
    """Crash recovery of a ``completed(stopped)`` row walks only the stages the bot
    really reached — never ``active`` (pre-ADR-0022 replayed
    ``joining → active → completed``, or rewrote the terminal to ``failed``)."""
    store = InMemoryControlStore()
    capture = _capture(7, state="requested")
    store.captures[capture.capture_id] = capture
    dispatcher = _dispatcher(store)
    # `needs_help` is not a FailureStage value — the row carries the stage the FSM
    # derives for it, exactly as the engine persists it.
    persisted_stage = "awaiting_admission" if stage == "needs_help" else stage
    store.reconcile_meetings = [{
        "id": 7, "status": "completed",
        "data": {
            "completion_reason": "stopped",
            "failure_stage": persisted_stage,
            "stop_requested": True,
        },
        "end_time": None,
    }]
    assert asyncio.run(dispatcher.reconcile_once()) == 1
    assert _emitted_states(store) == expected_path
    assert "active" not in _emitted_states(store)
    assert "failed" not in _emitted_states(store)
    assert store.captures["cap-1"].state == "completed"
    assert store.captures["cap-1"].failure_code is None


def test_recovery_gives_needs_help_its_own_steps():
    """A meeting row sitting at ``needs_help`` replays ``joining → needs_help`` —
    pre-ADR-0022 the table had no entry and recovery told the Hub nothing."""
    store = InMemoryControlStore()
    capture = _capture(7, state="requested")
    store.captures[capture.capture_id] = capture
    dispatcher = _dispatcher(store)
    store.reconcile_meetings = [
        {"id": 7, "status": "needs_help", "data": {}, "end_time": None}
    ]
    assert asyncio.run(dispatcher.reconcile_once()) == 1
    assert _emitted_states(store) == ["joining", "needs_help"]
    assert store.captures["cap-1"].state == "needs_help"


# ── invariant 5: lifecycle.v1 gains joining → needs_help ───────────────────────


def test_joining_can_escalate_to_needs_help():
    """The machine accepts the edge the bot needs when it is blocked at ``joining``
    (e.g. a members-only room detected before the lobby state resolves, #592)."""
    assert can_transition(BotStatus.JOINING, BotStatus.NEEDS_HELP)
