"""ADR-0022 stop backstop — a pre-admission stop whose direct teardown fails is retried.

The person's stop before admission keeps the stage (``stop_requested`` rides in
``meeting.data``; ``stopping`` is never written over ``joining`` /
``awaiting_admission`` / ``needs_help``). When the direct ``delete_workload``
then fails once (transient), the row stays at its stage — and it MUST still
converge: ``reconcile_stale_nonterminal_sweep`` treats it like ``stopping``
(skip the liveness gate, retry the teardown on a CONFIRMED verdict, post the
pre-active terminal carrying ``data.stop_requested`` so the FSM lands
``completed(stopped)`` with the stage kept). These tests pin that backstop on
both stop paths — the Hub's ``stop_capture`` route and DELETE /bots — and pin
the Hub outbox order end to end.
"""
from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timedelta, timezone

import pytest
from fastapi.testclient import TestClient

from meeting_api import create_app
from meeting_api.bot_spawn.fakes import FakeRuntimeClient, InMemoryMeetingRepo
from meeting_api.lifecycle import reconcile as reconcile_mod
from meeting_api.lifecycle.machine import TransitionSource
from meeting_api.lifecycle.stop_router import InMemoryCommandPublisher
from meeting_api.retention.fakes import InMemoryRetentionRepo, InMemoryRetentionStorage
from meeting_api.zaki_control.callbacks import ControlCallbackDispatcher
from meeting_api.zaki_control.fakes import InMemoryControlStore
from meeting_api.zaki_control.router import ControlConfig, build_router

from test_zaki_control import NOW, SECRET, SUBJECT, _capture, _ensure, _headers

LC = "/bots/internal/callback/lifecycle"
LOG = logging.getLogger("test.adr22.backstop")


class _HubCallbackRecorder:
    """Records the lifecycle→Hub callback seam for meetings with no control capture."""

    def __init__(self) -> None:
        self.calls: list[tuple[object, str]] = []

    async def record_lifecycle(self, meeting_row: dict, *, state: str) -> None:
        self.calls.append((meeting_row.get("id"), state))

# lifecycle paths the Hub's stop_capture can land on, keyed by the stage reached.
PATHS = {
    "joining": ["joining"],
    "awaiting_admission": ["joining", "awaiting_admission"],
    "needs_help_via_lobby": ["joining", "awaiting_admission", "needs_help"],
    "needs_help_from_joining": ["joining", "needs_help"],
}


def _stack(monkeypatch):
    """The REAL control router + lifecycle + runtime-callback routes over the
    in-memory stores, with the REAL ControlCallbackDispatcher feeding the Hub
    outbox — the same wiring the reviewer's probes drove."""
    monkeypatch.setenv("ADMIN_TOKEN", "meeting-token-test-secret-0123456789")
    store = InMemoryControlStore()
    repo = InMemoryMeetingRepo()
    runtime = FakeRuntimeClient()
    publisher = InMemoryCommandPublisher()
    dispatcher = ControlCallbackDispatcher(
        store,
        callback_url="https://hub.example/api/minutes/callback/v1",
        hmac_key="hub-callback-hmac-key-0123456789abcdef",
    )
    app = create_app(
        meeting_repo=repo, runtime=runtime, command_publisher=publisher,
        zaki_control_callback=dispatcher,
    )
    app.include_router(build_router(
        store=store,
        config=ControlConfig(enabled=True, operator_enabled=True, signing_secret=SECRET),
        meeting_repo=repo, runtime=runtime, command_publisher=publisher,
        retention_repo=InMemoryRetentionRepo(),
        retention_storage=InMemoryRetentionStorage(),
        callback_dispatcher=dispatcher, now=lambda: NOW,
    ))
    client = TestClient(app)
    assert client.post(
        "/api/zaki/control/v1/42/ensure", headers=_headers(), json=_ensure()
    ).status_code == 200
    r = client.post(
        "/api/zaki/control/v1/42/captures",
        headers=_headers("capture-request", "capture-key"), json=_capture(),
    )
    assert r.status_code == 200, r.text
    capture_id = r.json()["capture_id"]
    meeting = next(iter(repo._meetings.values()))
    cid = repo.sessions[-1]["session_uid"]
    return client, app, store, repo, runtime, capture_id, meeting, cid


def _hub_states(store: InMemoryControlStore) -> list[str]:
    return [
        e.body["data"]["state"] for e in store.callbacks.values()
        if e.body.get("event_type") == "minutes.capture.status"
    ]


def _walk(client: TestClient, cid: str, path: list[str]) -> None:
    for st in path:
        r = client.post(LC, json={"connection_id": cid, "status": st})
        assert r.status_code == 200, (st, r.text)


def _flaky_delete(runtime: FakeRuntimeClient) -> dict:
    """Make the FIRST ``delete_workload`` raise a transient error; later calls
    succeed. The workload stays alive (the default ``get_workload`` reports
    ``running``), which is exactly the orphaned-stop shape the sweep must kill."""
    calls = {"n": 0}
    orig = runtime.delete_workload

    async def flaky(wid):
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("transient runtime error")
        return await orig(wid)

    runtime.delete_workload = flaky
    return calls


def _post_lifecycle(app) -> object:
    """The sweep's terminal driver, wired exactly like ``__main__``: the
    in-process lifecycle entry under the runtime-destroy source."""
    apply = app.state.apply_lifecycle_event

    async def _post(body: dict):
        status_code, _content = await apply(
            body,
            transition_source=TransitionSource.RUNTIME_DESTROY,
            force_terminal_on_destroy=True,
        )
        return status_code

    return _post


async def _sweep_once(repo, runtime, post, *, stop_grace=0.0, active_grace=3600.0):
    """One nonterminal-sweep round with the production grace split INVERTED for
    the test: ``active_grace`` huge means ONLY ``stop_grace`` rows are listed —
    so a pre-admission ``stop_requested`` row that does not get ``stop_grace``
    never reaches the sweep at all."""
    return await reconcile_mod.reconcile_stale_nonterminal_sweep(
        repo, runtime, post,
        stop_grace=stop_grace, active_grace=active_grace, log=LOG,
    )


def _stop_capture(client: TestClient, capture_id: str) -> object:
    return client.post(
        f"/api/zaki/control/v1/42/captures/{capture_id}/stop",
        headers=_headers("stop-request", "stop-key"),
        json={
            "api_version": "zaki-control.v1", "request_id": "stop-request",
            "idempotency_key": "stop-key", "subject": SUBJECT,
            "capture_id": capture_id,
        },
    )


def _age_row(row: dict, seconds: float = 60.0) -> None:
    row["updated_at"] = (
        datetime.now(timezone.utc) - timedelta(seconds=seconds)
    ).isoformat()


def _continued_run_after_stop(monkeypatch, *, stop_active_bot: bool) -> None:
    """A meeting stopped once, then continued, must not inherit the old stop.

    Run 1 ends ``completed(stopped)``; run 2 walks to ``awaiting_admission`` and
    sits quiet for 60 s. At production graces (``stop_grace`` 45,
    ``active_grace`` 300) one sweep must leave the live lobby bot alone.
    """
    monkeypatch.setenv("ADMIN_TOKEN", "test-admin-token")
    repo, runtime = InMemoryMeetingRepo(), FakeRuntimeClient()
    hub = _HubCallbackRecorder()
    app = create_app(
        meeting_repo=repo,
        runtime=runtime,
        command_publisher=InMemoryCommandPublisher(),
        zaki_control_callback=hub,
    )
    client = TestClient(app)
    headers = {"x-user-id": "7"}
    body = {"platform": "google_meet", "native_meeting_id": "abc-defg-hij"}

    r = client.post("/bots", headers=headers, json=body)
    assert r.status_code == 201, r.text
    meeting_id = r.json()["id"]
    first_session = repo.sessions[-1]["session_uid"]
    first_workload = repo._meetings[meeting_id]["bot_container_id"]
    assert first_workload

    if stop_active_bot:
        _walk(client, first_session, ["joining", "awaiting_admission", "active"])
        stopped = client.delete(
            "/bots/google_meet/abc-defg-hij", headers=headers
        )
        assert stopped.status_code == 200, stopped.text
        landed = client.post(
            LC,
            json={
                "connection_id": first_session,
                "status": "completed",
                "completion_reason": "stopped",
            },
        )
        assert landed.status_code == 200, landed.text
    else:
        _walk(client, first_session, ["joining", "awaiting_admission"])
        stopped = client.delete(
            "/bots/google_meet/abc-defg-hij", headers=headers
        )
        assert stopped.status_code == 200, stopped.text
        landed = client.post(
            "/runtime/callback",
            json={"workloadId": first_workload, "state": "destroyed"},
        )
        assert landed.status_code == 200, landed.text

    row = repo._meetings[meeting_id]
    assert row["status"] == "completed"
    assert row["data"].get("completion_reason") == "stopped"
    hub_before = len(hub.calls)

    continued = client.post(
        "/bots", headers=headers, json={**body, "continue_meeting": True}
    )
    assert continued.status_code == 201, continued.text
    assert continued.json()["id"] == meeting_id
    second_session = repo.sessions[-1]["session_uid"]
    second_workload = repo._meetings[meeting_id]["bot_container_id"]
    assert second_session != first_session
    assert second_workload and second_workload != first_workload

    _walk(client, second_session, ["joining", "awaiting_admission"])
    row = repo._meetings[meeting_id]
    assert row["status"] == "awaiting_admission"
    _age_row(row, 60)

    n = asyncio.run(
        _sweep_once(
            repo,
            runtime,
            _post_lifecycle(app),
            stop_grace=45.0,
            active_grace=300.0,
        )
    )

    row = repo._meetings[meeting_id]
    assert second_workload not in runtime.deleted, "the sweep killed a live lobby bot nobody stopped"
    assert row["status"] == "awaiting_admission"
    assert "stop_requested" not in row["data"]
    assert not any(
        state in {"completed", "failed"}
        for _meeting_id, state in hub.calls[hub_before:]
    )
    assert n == 0


def test_continued_run_after_lobby_stop_does_not_inherit_stop_requested(monkeypatch):
    """q4: run 1 stopped by DELETE /bots at ``awaiting_admission``."""
    _continued_run_after_stop(monkeypatch, stop_active_bot=False)


def test_continued_run_after_active_stop_does_not_inherit_stop_requested(monkeypatch):
    """q4b: run 1 is the ordinary stop of an ``active`` bot."""
    _continued_run_after_stop(monkeypatch, stop_active_bot=True)


# ── defect 1: the stop's backstop retries a failed teardown ────────────────────


@pytest.mark.parametrize("path", ["joining", "awaiting_admission"])
def test_stop_capture_failed_teardown_is_retried_and_lands_completed_stopped(
    monkeypatch, path
):
    """Hub ``stop_capture`` at ``joining`` / ``awaiting_admission``: the direct
    teardown raises once, the workload stays alive — the sweep must retry the
    delete, land ``completed(stopped)`` with the stage kept, and tell the Hub
    ``[completed]``."""
    client, app, store, repo, runtime, capture_id, meeting, cid = _stack(monkeypatch)
    _walk(client, cid, PATHS[path])
    stage = PATHS[path][-1]
    calls = _flaky_delete(runtime)
    hub_before = _hub_states(store)

    r = _stop_capture(client, capture_id)
    assert r.status_code == 200, r.text
    row = repo._meetings[meeting["id"]]
    assert row["status"] == stage
    assert row["data"].get("stop_requested") is True
    assert calls["n"] == 1  # the direct teardown failed once

    n = asyncio.run(_sweep_once(repo, runtime, _post_lifecycle(app)))
    assert n == 1
    assert calls["n"] >= 2, "the sweep never retried the failed teardown"

    row = repo._meetings[meeting["id"]]
    assert row["status"] == "completed"
    assert row["data"].get("completion_reason") == "stopped"
    assert row["data"].get("failure_stage") == stage
    assert _hub_states(store)[len(hub_before):] == ["completed"]


def test_delete_bots_at_needs_help_failed_teardown_is_retried_and_lands_completed_stopped(
    monkeypatch,
):
    """DELETE /bots at ``needs_help``: same contract — one transient teardown
    failure, then the sweep retries, ``completed(stopped)`` (stage maps to
    ``awaiting_admission``, the sealed FailureStage), Hub told ``[completed]``."""
    client, app, store, repo, runtime, _capture_id, meeting, cid = _stack(monkeypatch)
    _walk(client, cid, PATHS["needs_help_via_lobby"])
    calls = _flaky_delete(runtime)
    hub_before = _hub_states(store)

    native = meeting.get("native_meeting_id") or meeting.get("platform_specific_id")
    r = client.delete(f"/bots/google_meet/{native}", headers={"x-user-id": "42"})
    assert r.status_code == 200, r.text
    row = repo._meetings[meeting["id"]]
    assert row["status"] == "needs_help"
    assert row["data"].get("stop_requested") is True
    assert calls["n"] == 1

    n = asyncio.run(_sweep_once(repo, runtime, _post_lifecycle(app)))
    assert n == 1
    assert calls["n"] >= 2, "the sweep never retried the failed teardown"

    row = repo._meetings[meeting["id"]]
    assert row["status"] == "completed"
    assert row["data"].get("completion_reason") == "stopped"
    # `needs_help` is a STATUS, not a FailureStage — the FSM records the stage
    # it derives (NEEDS_HELP → AWAITING_ADMISSION).
    assert row["data"].get("failure_stage") == "awaiting_admission"
    assert _hub_states(store)[len(hub_before):] == ["completed"]


# ── defect 2d: the Hub outbox after a pre-admission stop is exactly [completed] ──


@pytest.mark.parametrize("path", list(PATHS))
def test_hub_stop_never_tells_active_or_stopping(monkeypatch, path):
    """Route-level: the REAL ``stop_capture`` route + REAL dispatcher +
    ``/runtime/callback``. After the Hub's stop at ``joining`` /
    ``awaiting_admission`` / ``needs_help`` (both needs_help entries), the outbox
    order is the walked states then exactly ``[completed]`` — never ``active``
    or ``stopping`` (kills the mutant that makes the route replay the timeline)."""
    client, _app, store, repo, runtime, capture_id, meeting, cid = _stack(monkeypatch)
    _walk(client, cid, PATHS[path])
    hub_before = _hub_states(store)
    stage = PATHS[path][-1]

    r = _stop_capture(client, capture_id)
    assert r.status_code == 200, r.text
    row = repo._meetings[meeting["id"]]
    assert row["status"] == stage
    wl = row.get("bot_container_id")
    assert wl and wl in runtime.deleted

    # The workload's confirmed death lands the person's stop.
    r2 = client.post("/runtime/callback", json={"workloadId": wl, "state": "destroyed"})
    assert r2.status_code == 200, r2.text

    row = repo._meetings[meeting["id"]]
    assert row["status"] == "completed"
    assert row["data"].get("completion_reason") == "stopped"

    hub = _hub_states(store)
    assert hub[len(hub_before):] == ["completed"], hub
    assert "active" not in hub and "stopping" not in hub, hub
    assert "failed" not in hub[len(hub_before):], hub
