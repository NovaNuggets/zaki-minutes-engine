"""L-2036 — /health never runs the STT probe on the event loop.

The defect: ``health()`` called ``capability_health()`` synchronously, so once the ``stt``
verdict aged past its ``ttl_s`` a single ``GET /health`` ran ``_run_probe`` →
``urllib.request.urlopen`` ON the event loop — up to ``timeout_s`` (15s) during which EVERY
request in the process waited, and a probe with a tighter timeout failed. These tests pin the
fix: the row is served from ``_probe_cache`` while ONE refresh runs on a daemon thread
(single-flight, ``finally``-cleared), the refresh writes the cache exactly as ``_cached_probe``
does so the spawn gate sees it, and ``GET /livez`` answers with zero I/O for the chart's
liveness probe.
"""
from __future__ import annotations

import http.server
import logging
import threading
import time

import pytest
from fastapi.testclient import TestClient

from meeting_api import create_app
from meeting_api import config_preflight as cp
from meeting_api.bot_spawn.fakes import FakeRuntimeClient, InMemoryMeetingRepo

from conftest import wait_until

HEADERS = {"x-user-id": "7"}


@pytest.fixture(autouse=True)
def _admin_token(monkeypatch):
    monkeypatch.setenv("ADMIN_TOKEN", "test-admin-token")


@pytest.fixture(autouse=True)
def _fresh_probe_cache():
    cp._reset_probe_cache()
    yield
    cp._reset_probe_cache()


def _stt_spec():
    return cp.load_declaration()["capabilities"]["stt"]["probe"]


def _stt_ttl() -> float:
    return float(_stt_spec()["ttl_s"])


def _seed_stt_verdict(result: dict, age_s: float) -> None:
    """Put a verdict in ``_probe_cache`` ``age_s`` old — the way boot preflight or a past
    /health poll left it."""
    cp._probe_cache["stt"] = {"at": time.monotonic() - age_s, "result": result}


def _client() -> TestClient:
    return TestClient(
        create_app(meeting_repo=InMemoryMeetingRepo(), runtime=FakeRuntimeClient())
    )


async def test_stale_probe_never_blocks_health_livez_or_a_second_health(monkeypatch):
    """THE PIN (L-2036). RED on the base — the first ``GET /health`` runs the probe inline and
    stalls ~10s — GREEN at head: every call returns in <1s while the refresh is blocked mid-
    ``urlopen``, and exactly one ``_run_probe`` call happens for all three polls."""
    import httpx

    app = create_app()
    _seed_stt_verdict({"ok": True, "status": 200}, age_s=_stt_ttl() + 1)
    seeded_at = cp._probe_cache["stt"]["at"]
    gate = threading.Event()
    started = threading.Event()
    calls = []

    def blocking_probe(spec, env):
        calls.append(1)
        started.set()
        gate.wait(timeout=10)
        return {"ok": True, "status": 200}

    monkeypatch.setattr(cp, "_run_probe", blocking_probe)

    timings = {}
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://testserver"
        ) as client:
            t = time.monotonic()
            r_health1 = await client.get("/health")
            timings["GET /health #1"] = time.monotonic() - t
            assert r_health1.status_code == 200
            # the refresh is now inside the blocked probe — every call below must not wait for it
            assert started.wait(timeout=5), "a stale verdict must start exactly one refresh"

            t = time.monotonic()
            r_livez = await client.get("/livez")
            timings["GET /livez"] = time.monotonic() - t

            t = time.monotonic()
            r_health2 = await client.get("/health")
            timings["GET /health #2"] = time.monotonic() - t
    finally:
        gate.set()

    for label, elapsed in timings.items():
        assert elapsed < 1.0, (
            f"{label} took {elapsed:.2f}s — probe I/O must never ride the event loop"
        )
    assert r_livez.status_code == 200
    assert r_livez.json() == {"status": "ok", "service": "meeting-api"}
    assert r_health2.status_code == 200
    # the refresh completed once the gate opened and wrote the cache exactly as _cached_probe does
    assert wait_until(
        lambda: cp._probe_cache["stt"]["at"] != seeded_at, timeout=5
    ), "the refresh never wrote _probe_cache"
    assert len(calls) == 1, f"three polls during one blocked probe ran {len(calls)} probes"


def test_missing_verdict_serves_row_without_probe_then_refresh_reaches_spawn_gate(monkeypatch):
    """Cold cache: the first /health serves the ``stt`` row WITHOUT ``probe`` and starts one
    refresh; when it lands, ``_probe_cache`` holds the verdict exactly as ``_cached_probe``
    writes it, so ``cached_probe_verdict`` — the spawn gate's oracle — sees the config fault
    and ``POST /bots`` refuses (the test_config_contract.py seeded-cache shape, driven through
    /health instead)."""
    monkeypatch.delenv("ADMIN_API_URL", raising=False)
    verdict = {
        "ok": False,
        "status": 401,
        "kind": "unauthorized",
        "reason": "unauthorized — the configured token was REJECTED by the endpoint",
    }
    monkeypatch.setattr(cp, "_run_probe", lambda spec, env: verdict)
    client = _client()

    r = client.get("/health")
    assert r.status_code == 200
    stt = r.json()["capabilities"]["stt"]
    assert stt["state"] == cp.CONFIGURED
    assert "probe" not in stt, "no verdict yet → the row must not invent one"

    assert wait_until(lambda: cp._probe_cache.get("stt") is not None)
    assert cp._probe_cache["stt"]["result"] is verdict
    assert cp.cached_probe_verdict("stt")["kind"] == "unauthorized"

    r2 = client.post(
        "/bots",
        headers=HEADERS,
        json={"platform": "google_meet", "native_meeting_id": "cold-stt"},
    )
    assert r2.status_code == 503, r2.text
    assert "REJECTED" in r2.json()["detail"]


@pytest.mark.parametrize("age_s", [1, "ttl_s-1"])
def test_fresh_verdict_is_served_and_never_starts_a_refresh(monkeypatch, age_s):
    """A verdict inside ``ttl_s`` is served as today — and costs NOTHING: no refresh is
    scheduled, so the metered round-trip is not re-billed per poll. The age sweep covers both
    ends of the fresh range: just after a write and just before the ttl boundary."""
    import meeting_api.app as app_mod

    if isinstance(age_s, str):
        age_s = _stt_ttl() - 1
    _seed_stt_verdict({"ok": True, "status": 200}, age_s=age_s)
    scheduled = []
    monkeypatch.setattr(
        app_mod, "_schedule_probe_refresh",
        lambda app, names: scheduled.append(names),
    )
    calls = []
    monkeypatch.setattr(
        cp, "_run_probe", lambda spec, env: calls.append(1) or {"ok": True, "status": 200}
    )
    client = _client()
    for _ in range(3):
        r = client.get("/health")
        assert r.status_code == 200
        assert r.json()["capabilities"]["stt"]["probe"]["ok"] is True
    time.sleep(0.3)
    assert scheduled == [], "a fresh verdict must not schedule a refresh"
    assert calls == [], "a fresh verdict must not schedule a billed re-probe"


def test_verdict_exactly_at_ttl_boundary_is_stale(monkeypatch):
    """Boundary: ``age == ttl_s`` is stale — the same ``< ttl`` freshness rule
    ``_cached_probe`` applies — so the refresh is scheduled, not skipped."""
    import meeting_api.app as app_mod

    _seed_stt_verdict({"ok": True, "status": 200}, age_s=0)
    fixed = time.monotonic()
    cp._probe_cache["stt"]["at"] = fixed - _stt_ttl()
    monkeypatch.setattr(time, "monotonic", lambda: fixed)
    scheduled = []
    monkeypatch.setattr(
        app_mod, "_schedule_probe_refresh",
        lambda app, names: scheduled.append(names),
    )
    client = _client()
    r = client.get("/health")
    assert r.status_code == 200
    assert scheduled == [["stt"]], (
        "a verdict exactly ttl_s old must schedule a refresh"
    )


_HEALTH_ROW_VERDICTS = {
    "ok": {"ok": True, "status": 200},
    "unauthorized": {
        "ok": False, "status": 401, "kind": "unauthorized", "reason": "r",
    },
    "invalid_endpoint": {
        "ok": False, "status": 404, "kind": "invalid_endpoint", "reason": "r",
    },
    "exhausted": {
        "ok": False, "status": 402, "kind": "exhausted", "reason": "r",
    },
    "unreachable": {"ok": False, "kind": "unreachable", "reason": "r"},
    "kindless_failure": {"ok": False, "reason": "r"},
}


@pytest.mark.parametrize("age", ["1s", "ttl-1", "ttl", "ttl+1"])
@pytest.mark.parametrize("verdict_kind", list(_HEALTH_ROW_VERDICTS))
def test_health_row_tells_the_truth_for_every_verdict_and_age(
    monkeypatch, verdict_kind, age
):
    """The whole demote/fresh partition of ``_capability_health_rows``, through GET
    /health: EVERY verdict kind the probe can produce — ok, each config-fault kind,
    ``unreachable`` and a kind-less failure — at EVERY age around ``ttl_s`` (read from the
    declaration). ``probe`` is served verbatim; ``state`` is ``configured`` iff the verdict
    is ok (any failure demotes, fresh or stale); a verdict aged ``>= ttl_s`` schedules
    exactly one refresh and a fresher one schedules none; and no poll ever runs the probe
    itself."""
    import meeting_api.app as app_mod

    ttl = _stt_ttl()
    age_s = {"1s": 1.0, "ttl-1": ttl - 1, "ttl": ttl, "ttl+1": ttl + 1}[age]
    verdict = _HEALTH_ROW_VERDICTS[verdict_kind]
    _seed_stt_verdict(verdict, age_s=age_s)
    scheduled, calls = [], []
    monkeypatch.setattr(
        app_mod, "_schedule_probe_refresh",
        lambda app, names: scheduled.append(names),
    )
    monkeypatch.setattr(
        cp, "_run_probe", lambda spec, env: calls.append(1) or {"ok": True}
    )
    client = _client()
    r = client.get("/health")
    assert r.status_code == 200
    row = r.json()["capabilities"]["stt"]
    assert row["probe"] == verdict
    assert row["state"] == (cp.CONFIGURED if verdict["ok"] else cp.MISCONFIGURED)
    stale = age_s >= ttl
    assert scheduled == ([["stt"]] if stale else [])
    assert calls == []


def test_single_flight_while_a_refresh_is_blocked(monkeypatch):
    """Several stale polls during ONE blocked probe start exactly ONE ``_run_probe`` — the
    single-flight guard is what keeps a polling kubelet from billing a probe per request."""
    _seed_stt_verdict({"ok": True, "status": 200}, age_s=_stt_ttl() + 1)
    gate = threading.Event()
    started = threading.Event()
    calls = []

    def blocking_probe(spec, env):
        calls.append(1)
        started.set()
        gate.wait(timeout=10)
        return {"ok": True, "status": 200}

    monkeypatch.setattr(cp, "_run_probe", blocking_probe)
    client = _client()
    try:
        for _ in range(3):
            assert client.get("/health").status_code == 200
        assert started.wait(timeout=5)
        # still inside the block: every poll above was served from the stale verdict
        assert len(calls) == 1
    finally:
        gate.set()
    time.sleep(0.2)
    assert len(calls) == 1, f"polls during one blocked probe ran {len(calls)} probes"


@pytest.mark.parametrize("start_exc", [RuntimeError, MemoryError])
def test_thread_start_failure_clears_in_flight_and_the_next_stale_poll_retries(
    monkeypatch, caplog, start_exc
):
    """A ``Thread.start()`` failure between the in-flight mark and ``_run`` must clear the
    mark under the lock: that stale poll still answers 200 from the cache, the next stale
    poll starts exactly one refresh, and the landed verdict is what the spawn gate reads.
    The ``except`` is ``BaseException`` — the pin runs over a ``RuntimeError`` AND a
    ``MemoryError`` so a handler narrowed below ``Exception`` cannot hide."""
    import meeting_api.app as app_mod

    _seed_stt_verdict({"ok": True, "status": 200}, age_s=_stt_ttl() + 1)
    verdict = {"ok": True, "status": 200, "refreshed": True}
    calls = []

    def probe(spec, env):
        calls.append(1)
        return verdict

    monkeypatch.setattr(cp, "_run_probe", probe)

    real_thread = threading.Thread
    failures = {"n": 1}

    class FlakyThread(real_thread):
        def start(self):
            if failures["n"]:
                failures["n"] -= 1
                raise start_exc("can't start new thread")
            return super().start()

    monkeypatch.setattr(app_mod.threading, "Thread", FlakyThread)

    app = create_app()
    client = TestClient(app, raise_server_exceptions=False)
    with caplog.at_level(logging.WARNING, logger="meeting_api.app"):
        r1 = client.get("/health")
    assert r1.status_code == 200, r1.text
    assert app.state.probe_refresh_in_flight is False, (
        "a failed Thread.start() must clear the in-flight mark"
    )
    assert calls == [], "a thread that never started must not run the probe"
    assert any("probe refresh could not start" in r.message for r in caplog.records), (
        "a failed Thread.start() must be logged once"
    )
    start_record = next(
        r for r in caplog.records if "probe refresh could not start" in r.message
    )
    assert start_record.exc_info is not None, (
        "the start-failure warning must carry its traceback"
    )

    r2 = client.get("/health")
    assert r2.status_code == 200, r2.text
    assert wait_until(
        lambda: cp.cached_probe_verdict("stt", max_age_s=_stt_ttl()) == verdict
    ), "the next stale poll must start a refresh that lands the verdict"
    assert calls == [1], f"expected exactly one refresh probe, got {calls}"
    assert app.state.probe_refresh_in_flight is False


def test_thread_build_failure_clears_in_flight_and_the_next_stale_poll_retries(
    monkeypatch,
):
    """Sibling of the start-failure pin: ``Thread(...)`` itself raising — ``MemoryError``
    under the same memory exhaustion ``start()`` sees — is inside the ``try`` too. That
    stale poll still answers 200 from the cache, the mark is cleared, and the next stale
    poll lands the verdict. ``MemoryError`` IS an ``Exception``, so a ``Thread`` built
    outside the ``try`` makes /health answer 500 and wedges the mark."""
    import meeting_api.app as app_mod

    _seed_stt_verdict({"ok": True, "status": 200}, age_s=_stt_ttl() + 1)
    verdict = {"ok": True, "status": 200, "refreshed": True}
    calls = []

    def probe(spec, env):
        calls.append(1)
        return verdict

    monkeypatch.setattr(cp, "_run_probe", probe)

    real_thread = threading.Thread
    failures = {"n": 1}

    class BuildFailsThread(real_thread):
        def __init__(self, *args, **kwargs):
            if (
                kwargs.get("name") == "meeting-api-config-probe-refresh"
                and failures["n"]
            ):
                failures["n"] -= 1
                raise MemoryError("cannot allocate the thread")
            super().__init__(*args, **kwargs)

    monkeypatch.setattr(app_mod.threading, "Thread", BuildFailsThread)

    app = create_app()
    client = TestClient(app, raise_server_exceptions=False)
    r1 = client.get("/health")
    assert r1.status_code == 200, r1.text
    assert app.state.probe_refresh_in_flight is False, (
        "a Thread() that raises must clear the in-flight mark"
    )
    assert calls == [], "a thread that was never built must not run the probe"

    r2 = client.get("/health")
    assert r2.status_code == 200, r2.text
    assert wait_until(
        lambda: cp.cached_probe_verdict("stt", max_age_s=_stt_ttl()) == verdict
    ), "the next stale poll must start a refresh that lands the verdict"
    assert calls == [1], f"expected exactly one refresh probe, got {calls}"
    assert app.state.probe_refresh_in_flight is False


@pytest.mark.parametrize("refresh_exc", [OSError, ValueError, KeyError])
def test_failed_refresh_clears_in_flight_and_the_next_stale_poll_retries(
    monkeypatch, caplog, refresh_exc
):
    """A refresh that raises clears the in-flight mark in ``finally`` — the next stale poll
    may start another — and the failure is logged, never silent. The ``except`` is
    ``Exception`` — the pin runs over an ``OSError``, a ``ValueError`` and a ``KeyError``
    so a handler narrowed below ``Exception`` cannot hide."""
    _seed_stt_verdict({"ok": True, "status": 200}, age_s=_stt_ttl() + 1)
    calls = []

    def boom(spec, env):
        calls.append(1)
        raise refresh_exc("probe exploded")

    monkeypatch.setattr(cp, "_run_probe", boom)
    app = create_app()
    client = TestClient(app)
    with caplog.at_level(logging.WARNING, logger="meeting_api.app"):
        assert client.get("/health").status_code == 200
        assert wait_until(lambda: len(calls) == 1), "the refresh never ran the probe"
        assert wait_until(lambda: not app.state.probe_refresh_in_flight), (
            "a raised probe must clear the in-flight mark in finally"
        )
        assert client.get("/health").status_code == 200
        assert wait_until(lambda: len(calls) == 2), (
            "the next stale poll must be able to start another refresh"
        )
    assert any("probe refresh failed" in r.message for r in caplog.records), (
        "a failed refresh must be logged"
    )
    refresh_record = next(
        r for r in caplog.records if "probe refresh failed" in r.message
    )
    assert refresh_record.exc_info is not None, (
        "the failed-refresh warning must carry its traceback"
    )


@pytest.mark.parametrize("which", ["refresh", "start"])
def test_each_warning_is_logged_exactly_once_at_warning_with_traceback(
    monkeypatch, caplog, which
):
    """Both warnings — the failed refresh and the thread that cannot start — are logged
    EXACTLY once, at ``WARNING`` on the ``meeting_api.app`` logger, with ``exc_info``
    set. A duplicated, re-levelled or trace-less warning is a lie in the log the on-call
    reads at 3am."""
    import meeting_api.app as app_mod

    _seed_stt_verdict({"ok": True, "status": 200}, age_s=_stt_ttl() + 1)
    if which == "refresh":
        def boom(spec, env):
            raise ValueError("probe exploded")
        monkeypatch.setattr(cp, "_run_probe", boom)
        msg = "probe refresh failed"
    else:
        real_thread = threading.Thread

        class StartFailsThread(real_thread):
            def start(self):
                if self.name == "meeting-api-config-probe-refresh":
                    raise RuntimeError("can't start new thread")
                return super().start()

        monkeypatch.setattr(app_mod.threading, "Thread", StartFailsThread)
        msg = "probe refresh could not start"
    app = create_app()
    client = TestClient(app, raise_server_exceptions=False)
    with caplog.at_level(logging.WARNING, logger="meeting_api.app"):
        assert client.get("/health").status_code == 200
        assert wait_until(lambda: not app.state.probe_refresh_in_flight), (
            "the refresh never finished"
        )
        time.sleep(0.1)
    records = [r for r in caplog.records if msg in r.getMessage()]
    assert len(records) == 1, (
        f"expected exactly one {msg!r} warning, got {len(records)}"
    )
    record = records[0]
    assert record.levelno == logging.WARNING
    assert record.name == "meeting_api.app"
    assert record.exc_info is not None, "the warning must carry its traceback"


def test_unconfigured_capability_never_probes(monkeypatch):
    """env state != ``configured`` → no probe, no refresh, no ``probe`` key — the expensive
    billed round-trip only exists to verify a capability that is actually configured."""
    import meeting_api.app as app_mod

    monkeypatch.delenv("TRANSCRIPTION_SERVICE_URL", raising=False)
    monkeypatch.delenv("TRANSCRIPTION_SERVICE_TOKEN", raising=False)
    scheduled = []
    monkeypatch.setattr(
        app_mod, "_schedule_probe_refresh",
        lambda app, names: scheduled.append(names),
    )
    calls = []
    monkeypatch.setattr(
        cp, "_run_probe", lambda spec, env: calls.append(1) or {"ok": True}
    )
    client = _client()
    r = client.get("/health")
    stt = r.json()["capabilities"]["stt"]
    assert stt["state"] == cp.NOT_CONFIGURED
    assert "probe" not in stt
    time.sleep(0.3)
    assert scheduled == [], "an unconfigured capability must never schedule a refresh"
    assert calls == [], "an unconfigured capability must never start a probe"


_STT_ENV_CASES = [
    pytest.param(True, True, cp.CONFIGURED, id="both-set"),
    pytest.param(False, False, cp.NOT_CONFIGURED, id="neither-set"),
    pytest.param(True, False, cp.MISCONFIGURED, id="url-only"),
    pytest.param(False, True, cp.MISCONFIGURED, id="token-only"),
]


def _set_stt_env(monkeypatch, url_set: bool, token_set: bool) -> None:
    if url_set:
        monkeypatch.setenv("TRANSCRIPTION_SERVICE_URL", "http://stt.test/transcribe")
    else:
        monkeypatch.delenv("TRANSCRIPTION_SERVICE_URL", raising=False)
    if token_set:
        monkeypatch.setenv("TRANSCRIPTION_SERVICE_TOKEN", "test-stt-token")
    else:
        monkeypatch.delenv("TRANSCRIPTION_SERVICE_TOKEN", raising=False)


@pytest.mark.parametrize("url_set,token_set,expected", _STT_ENV_CASES)
def test_stt_env_state_gates_probe_scheduling(
    monkeypatch, url_set, token_set, expected
):
    """Every env tri-state, schedule side: ONLY ``configured`` may schedule a refresh.
    A half-configured ``stt`` (``misconfigured``) must behave exactly like
    ``not_configured`` — no ``probe`` key, no scheduled refresh, no billed call. This pins
    both ``state == CONFIGURED`` guards' schedule half against ``!= NOT_CONFIGURED``."""
    import meeting_api.app as app_mod

    _set_stt_env(monkeypatch, url_set, token_set)
    scheduled = []
    monkeypatch.setattr(
        app_mod, "_schedule_probe_refresh",
        lambda app, names: scheduled.append(names),
    )
    calls = []
    monkeypatch.setattr(
        cp, "_run_probe", lambda spec, env: calls.append(1) or {"ok": True}
    )
    client = _client()
    r = client.get("/health")
    assert r.status_code == 200
    stt = r.json()["capabilities"]["stt"]
    assert stt["state"] == expected
    if expected == cp.CONFIGURED:
        assert scheduled == [["stt"]], (
            "a configured stt with a cold cache must schedule exactly one refresh"
        )
    else:
        assert "probe" not in stt
        time.sleep(0.3)
        assert scheduled == [], (
            "a capability whose env state is not configured must never schedule a refresh"
        )
    assert calls == [], "the schedule side must never run a probe itself"


@pytest.mark.parametrize("url_set,token_set,expected", _STT_ENV_CASES)
def test_stt_env_state_gates_the_refresh_itself(
    monkeypatch, url_set, token_set, expected
):
    """Refresh side: ``_refresh_stale_probes`` re-derives the env state before probing —
    a capability named by a refresh but not ``configured`` is skipped, so a stray schedule
    can never bill a probe for a half-configured capability."""
    import meeting_api.app as app_mod

    _set_stt_env(monkeypatch, url_set, token_set)
    calls = []
    monkeypatch.setattr(
        cp, "_run_probe", lambda spec, env: calls.append(1) or {"ok": True}
    )
    app_mod._refresh_stale_probes(["stt"])
    if expected == cp.CONFIGURED:
        assert calls == [1], "a configured stt must be probed by the refresh"
    else:
        assert calls == [], (
            "a capability whose env state is not configured must never be probed"
        )


def test_refresh_rechecks_env_state_before_probing(monkeypatch):
    """The refresh thread re-derives ``capability_states`` at run time: a capability that read
    ``configured`` at poll time but is not by the time the thread runs is never probed."""
    _seed_stt_verdict({"ok": True, "status": 200}, age_s=_stt_ttl() + 1)
    states_calls = {"n": 0}

    def flipping_states(env=None):
        states_calls["n"] += 1
        if states_calls["n"] == 1:
            return {"stt": cp.CONFIGURED, "object_storage": cp.NOT_CONFIGURED}
        return {"stt": cp.NOT_CONFIGURED, "object_storage": cp.NOT_CONFIGURED}

    monkeypatch.setattr(cp, "capability_states", flipping_states)
    calls = []
    monkeypatch.setattr(
        cp, "_run_probe", lambda spec, env: calls.append(1) or {"ok": True}
    )
    app = create_app()
    client = TestClient(app)
    assert client.get("/health").status_code == 200
    assert wait_until(lambda: not app.state.probe_refresh_in_flight), (
        "the refresh never finished"
    )
    assert calls == [], "a capability no longer configured must not be probed"


@pytest.mark.parametrize("age_s", [1, "ttl_s-1"])
def test_refresh_rechecks_freshness_before_it_bills(monkeypatch, age_s):
    """The refresh-side twin of the row's freshness guard: ``_refresh_stale_probes``
    calls ``_cached_probe`` WITHOUT ``force``, so the ttl rule is re-applied at run
    time — a verdict that refreshed (or was seeded) fresh meanwhile is NOT re-billed,
    and the cache entry is served untouched, the same object. This is the docstring's
    "a verdict that refreshed meanwhile is not re-billed", driven directly like
    ``test_stt_env_state_gates_the_refresh_itself``."""
    import meeting_api.app as app_mod

    ttl = _stt_ttl()
    age = ttl - 1 if isinstance(age_s, str) else age_s
    seeded = {"ok": True, "status": 200}
    _seed_stt_verdict(seeded, age_s=age)
    calls = []
    monkeypatch.setattr(
        cp, "_run_probe", lambda spec, env: calls.append(1) or {"ok": True}
    )
    app_mod._refresh_stale_probes(["stt"])
    assert calls == [], "a fresh verdict must not be re-billed by the refresh"
    assert cp._probe_cache["stt"]["result"] is seeded


def test_refresh_still_bills_a_genuinely_stale_verdict_once(monkeypatch):
    """Control for the freshness re-check: a genuinely stale verdict IS re-probed —
    exactly once — so the fresh cases above cannot pass on a refresh that never
    probes at all."""
    import meeting_api.app as app_mod

    _seed_stt_verdict({"ok": True, "status": 200}, age_s=_stt_ttl() + 1)
    calls = []
    monkeypatch.setattr(
        cp, "_run_probe",
        lambda spec, env: calls.append(1) or {"ok": True, "status": 200},
    )
    app_mod._refresh_stale_probes(["stt"])
    assert calls == [1], f"expected exactly one refresh probe, got {calls}"


def test_refresh_sends_the_declared_request_with_the_live_env(monkeypatch):
    """The refresh's probe request itself, end to end: every other refresh test stubs
    ``_run_probe`` with a lambda that ignores ``(spec, env)``, so nothing pinned WHICH url,
    bearer or body the off-loop refresh sends. This drives ``GET /health``'s refresh through
    the REAL ``_run_probe`` → ``_http_probe`` → ``urlopen`` against a loopback backend that
    answers like a real one — 404 off the declared path, 401 without a bearer, else 200 —
    and asserts the request on the wire: exactly one POST, to the declared path, carrying
    the bearer and the audio body, which lands the fresh verdict the spawn gate reads."""
    seen = []

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
            seen.append(
                (self.path, bool(self.headers.get("Authorization")), len(body))
            )
            code = (
                404
                if self.path != "/v1/audio/transcriptions"
                else (401 if not self.headers.get("Authorization") else 200)
            )
            self.send_response(code)
            self.end_headers()

        def log_message(self, *args):
            pass

    srv = http.server.HTTPServer(("127.0.0.1", 0), Handler)
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()
    try:
        monkeypatch.setenv(
            "TRANSCRIPTION_SERVICE_URL",
            f"http://127.0.0.1:{srv.server_address[1]}",
        )
        monkeypatch.setenv("TRANSCRIPTION_SERVICE_TOKEN", "tok")
        ttl = _stt_ttl()
        _seed_stt_verdict({"ok": True, "status": 200}, age_s=ttl + 1)
        app = create_app(
            meeting_repo=InMemoryMeetingRepo(), runtime=FakeRuntimeClient()
        )
        client = TestClient(app)
        assert client.get("/health").status_code == 200
        assert wait_until(lambda: not app.state.probe_refresh_in_flight), (
            "the refresh never finished"
        )
        assert len(seen) == 1, seen
        path, has_bearer, n = seen[0]
        assert path == "/v1/audio/transcriptions"
        assert has_bearer
        assert n > 1000  # the audio body, not an empty POST
        row = client.get("/health").json()["capabilities"]["stt"]
        assert row == {"state": "configured", "probe": {"ok": True, "status": 200}}
        assert cp.cached_probe_verdict("stt", max_age_s=ttl) == {
            "ok": True,
            "status": 200,
        }
    finally:
        srv.shutdown()
        srv.server_close()
        th.join(5)


def test_configured_capability_without_a_probe_never_schedules(monkeypatch):
    """``object_storage`` is ``configured`` but declares no ``probe`` — /health must not
    schedule a refresh for it (there is nothing to verify)."""
    import meeting_api.app as app_mod

    monkeypatch.setenv("MINIO_ACCESS_KEY", "ak")
    monkeypatch.setenv("MINIO_SECRET_KEY", "sk")
    _seed_stt_verdict({"ok": True, "status": 200}, age_s=1)  # stt fresh → only os could schedule
    scheduled = []
    monkeypatch.setattr(
        app_mod, "_schedule_probe_refresh",
        lambda app, names: scheduled.append(names),
    )
    client = _client()
    r = client.get("/health")
    assert r.status_code == 200
    assert "probe" not in r.json()["capabilities"]["object_storage"]
    assert scheduled == [], "a capability with no probe spec must not schedule a refresh"


def test_refresh_skips_a_capability_with_no_probe_declared(monkeypatch):
    """``_refresh_stale_probes`` re-reads the declaration: a CONFIGURED capability with no
    ``probe`` spec is a no-op, never a crash inside ``_cached_probe``."""
    import meeting_api.app as app_mod

    monkeypatch.setenv("MINIO_ACCESS_KEY", "ak")
    monkeypatch.setenv("MINIO_SECRET_KEY", "sk")
    app_mod._refresh_stale_probes(["object_storage"])


def test_stale_config_fault_verdict_still_demotes_while_refresh_runs(monkeypatch):
    """A stale verdict is served AS IT STANDS: a config fault keeps the row ``misconfigured``
    even while its refresh is in flight — a poll never greens a broken backend."""
    _seed_stt_verdict(
        {
            "ok": False,
            "status": 401,
            "kind": "unauthorized",
            "reason": "unauthorized — the configured token was REJECTED by the endpoint",
        },
        age_s=_stt_ttl() + 1,
    )
    gate = threading.Event()
    started = threading.Event()

    def blocking_probe(spec, env):
        started.set()
        gate.wait(timeout=10)
        return {"ok": True, "status": 200}

    monkeypatch.setattr(cp, "_run_probe", blocking_probe)
    app = create_app(
        meeting_repo=InMemoryMeetingRepo(), runtime=FakeRuntimeClient()
    )
    client = TestClient(app)
    try:
        r = client.get("/health")
        assert r.status_code == 200
        assert started.wait(timeout=5), "the stale verdict must start a refresh"
        stt = r.json()["capabilities"]["stt"]
        assert stt["state"] == cp.MISCONFIGURED
        assert stt["probe"]["ok"] is False
        assert stt["probe"]["kind"] == "unauthorized"
        # A SECOND poll while the same refresh is still blocked is served the SAME stale
        # verdict — the cache entry is evicted only when the refresh writes its result, so
        # a poll mid-refresh can never green a broken backend.
        r2 = client.get("/health")
        assert r2.status_code == 200
        stt2 = r2.json()["capabilities"]["stt"]
        assert stt2["state"] == cp.MISCONFIGURED
        assert stt2["probe"]["ok"] is False
        assert stt2["probe"]["kind"] == "unauthorized"
    finally:
        gate.set()
    assert wait_until(lambda: not app.state.probe_refresh_in_flight), (
        "the refresh never finished — the test must not return with it running"
    )


def test_refresh_thread_is_a_daemon(monkeypatch):
    """The refresh runs on a DAEMON thread: a probe that hangs must never keep the process
    alive at interpreter shutdown. (A deadline on the hang itself is L-2038, out of scope.)"""
    _seed_stt_verdict({"ok": True, "status": 200}, age_s=_stt_ttl() + 1)
    gate = threading.Event()
    started = threading.Event()

    def blocking_probe(spec, env):
        started.set()
        gate.wait(timeout=10)
        return {"ok": True, "status": 200}

    monkeypatch.setattr(cp, "_run_probe", blocking_probe)
    app = create_app(
        meeting_repo=InMemoryMeetingRepo(), runtime=FakeRuntimeClient()
    )
    client = TestClient(app)
    try:
        assert client.get("/health").status_code == 200
        assert started.wait(timeout=5), "the stale verdict must start a refresh"
        refresh = [
            t for t in threading.enumerate()
            if t.name == "meeting-api-config-probe-refresh"
        ]
        assert len(refresh) == 1, "expected exactly one refresh thread in flight"
        assert refresh[0].daemon is True, "the refresh thread must be a daemon"
    finally:
        gate.set()
    assert wait_until(lambda: not app.state.probe_refresh_in_flight), (
        "the refresh never finished — the test must not return with it running"
    )


def test_livez_does_no_io(monkeypatch):
    """``GET /livez`` answers ``{"status": "ok", "service": "meeting-api"}`` with ZERO I/O:
    capability health, the pipeline probe and redis are all rigged to explode — it still
    answers 200 in <1s. It is the chart's liveness surface; ``/health`` stays readiness."""
    import meeting_api.app as app_mod

    def boom(*args, **kwargs):
        raise AssertionError("livez must not touch health, pipeline or redis")

    monkeypatch.setattr(cp, "capability_health", boom)
    monkeypatch.setattr(cp, "capability_states", boom)
    monkeypatch.setattr(app_mod, "_pipeline_health", boom)
    monkeypatch.setattr(app_mod, "_capability_health_rows", boom)

    app = create_app()
    # wire the pipeline state so /health WOULD do work — livez must ignore all of it
    app.state.pipeline_ticks = {"segment-consumer": time.monotonic()}
    app.state.pipeline_redis = object()
    app.state.pipeline_stream = "transcription_segments"
    app.state.pipeline_group = "collector_group"
    client = TestClient(app)

    t = time.monotonic()
    r = client.get("/livez")
    elapsed = time.monotonic() - t
    assert r.status_code == 200 and elapsed < 1.0, f"/livez took {elapsed:.2f}s"
    assert r.json() == {"status": "ok", "service": "meeting-api"}


def test_preflight_still_seeds_the_probe_cache_synchronously(monkeypatch):
    """Boot is unchanged: ``preflight()`` probes synchronously (``force_probe``) BEFORE the
    server serves and seeds ``_probe_cache`` — the spawn gate has a verdict from boot, not
    from the first /health poll."""
    verdict = {"ok": True, "status": 200}
    monkeypatch.setattr(cp, "_run_probe", lambda spec, env: verdict)
    report = cp.preflight()
    assert report["capabilities"]["stt"]["probe"]["ok"] is True
    assert cp._probe_cache["stt"]["result"] is verdict
    assert cp.cached_probe_verdict("stt")["ok"] is True
