"""Synthetic Switch reports through the coordinator, HA bus and light services."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace

from homeassistant.core import Context, callback
import pytest

from custom_components.ikea_bilresa import binding
from custom_components.ikea_bilresa.const import (
    DATA_CURRENT_COUNT,
    DATA_TOTAL_COUNT,
    EVENT_BILRESA,
    ROLE_BUTTON,
    ROLE_SCROLL_DOWN,
    ROLE_SCROLL_UP,
    SUBENTRY_BINDING,
)
from custom_components.ikea_bilresa.coordinator import BilresaCoordinator
from custom_components.ikea_bilresa.matter_ws import MatterWSClient
from custom_components.ikea_bilresa.model import BilresaWheel, SwitchEndpoint


@pytest.fixture
async def rig(hass, monkeypatch):
    """Use real HA dispatch, a controllable output timer and no physical devices."""
    coordinator = BilresaCoordinator(hass, "ws://example.invalid/ws")
    events, calls, timers, fades = [], [], [], []
    clock = SimpleNamespace(now=0.0)
    monkeypatch.setattr(binding, "time", SimpleNamespace(monotonic=lambda: clock.now))

    def later(_hass, delay, fn):
        due = clock.now + delay
        timers.append((due, fn))
        return lambda: timers.remove((due, fn)) if (due, fn) in timers else None

    def flush():
        for due, fn in list(timers):
            if due <= clock.now:
                timers.remove((due, fn))
                fn(None)

    @callback
    def capture(event):
        data = event.data
        events.append(
            (data["node_id"], data["channel"], data["direction"], data["notches"])
        )

    @callback
    def record(call):
        fades.append(call.data.get("transition"))
        calls.append(
            (call.service, call.data.get("brightness"), call.data["entity_id"])
        )

    monkeypatch.setattr(binding, "async_call_later", later)
    unsubscribe = hass.bus.async_listen(EVENT_BILRESA, capture)
    hass.services.async_register("light", "turn_on", record)
    hass.services.async_register("light", "turn_off", record)
    hass.services.async_register("homeassistant", "toggle", record)
    hass.states.async_set(
        "light.group", "on", {"brightness": 128, "entity_id": ["light.a", "light.b"]}
    )
    hass.states.async_set("light.other", "on", {"brightness": 100})
    entries = {}
    for node in range(1, 5):
        coordinator.wheels[node] = BilresaWheel(
            node,
            "Wheel",
            "BILRESA scroll wheel",
            None,
            {
                ep: SwitchEndpoint(ep, (ep - 1) // 3 + 1, role, 18)
                for ep, role in enumerate(
                    (ROLE_SCROLL_UP, ROLE_SCROLL_DOWN, ROLE_BUTTON) * 3, 1
                )
            },
        )
        for channel, target in [(1, "light.group"), (2, "light.other")]:
            entries[node, channel] = SimpleNamespace(
                subentry_type=SUBENTRY_BINDING,
                data={
                    "node_id": node,
                    "channel": channel,
                    "target": target,
                    "step": 3,
                    "transition": 0.2,
                },
            )
    coordinator.async_setup_bindings(SimpleNamespace(subentries=entries))

    ws = MatterWSClient("ws://example.invalid/ws", None, coordinator._on_event)

    def send(number, ep=1, event=1, count=None, node=1, *, fallback=False):
        payload = {DATA_CURRENT_COUNT if event == 5 else DATA_TOTAL_COUNT: count}
        report = {
            "node_id": node,
            "endpoint_id": ep,
            "cluster_id": 59,
            "event_id": event,
            "data": payload,
        }
        if number is not None:
            report["event_number"] = number
        if fallback:
            ws._handle_message({"event": "node_event", "data": report}, {})
        else:
            coordinator._client._handle_event("node_event", SimpleNamespace(**report))

    try:
        yield SimpleNamespace(
            send=send,
            events=events,
            calls=calls,
            fades=fades,
            clock=clock,
            flush=flush,
            timers=timers,
            coordinator=coordinator,
            drain=hass.async_block_till_done,
        )
    finally:
        coordinator._detach_bindings()
        unsubscribe()


async def test_numbered_replay_reversal_and_isolation(rig):
    send = rig.send
    send(10)
    send(10, fallback=True)  # repeated InitialPress after source switch
    send(12, 1, 5, 4)
    send(11, 1, 5, 2)  # a delayed count, not a wrap
    send(13, 1, 6, 5, fallback=True)
    send(13, 1, 6, 5)
    send(9, 2, 6, 3)  # old opposite endpoint
    send(14, 2)
    send(15, 1)  # immediate real reversal
    send(16, 2, 6, 1)
    send(17, 1, 6, 1)
    send(10, 4)
    send(10, 2, node=2)
    await rig.drain()
    assert rig.events == [
        (1, 1, "up", 1),
        (1, 1, "up", 3),
        (1, 1, "up", 1),
        (1, 1, "down", 1),
        (1, 1, "up", 1),
        (1, 2, "up", 1),
        (2, 1, "down", 1),
    ]
    assert rig.calls == [
        ("turn_on", 136, "light.group"),
        ("turn_on", 108, "light.other"),
    ]
    rig.clock.now = 0.25
    rig.flush()
    await rig.drain()
    assert rig.calls[-1] == ("turn_on", 159, "light.group")


async def test_overdue_timer_cannot_replay_an_older_target(rig):
    trace = rig.coordinator.rotation_trace
    trace.set_enabled(True)
    rig.send(1)
    await rig.drain()
    rig.clock.now = 0.05
    rig.send(2, 1, 5, 3)
    rig.clock.now = 0.21  # loop resumed with newer input ahead of an overdue timer
    rig.send(3, 1, 5, 5)
    await rig.drain()
    rig.flush()
    await rig.drain()
    assert [c[1] for c in rig.calls] == [136, 166]
    assert [
        row["brightness"]
        for row in trace.dump()
        if row["kind"] == "brightness_dispatch"
    ] == [136, 166]
    assert [e[3] for e in rig.events] == [1, 2, 2]


@pytest.mark.parametrize(
    ("ep", "stale", "expected"), [(1, 60, [159, 174]), (2, 210, [97, 82])]
)
async def test_group_member_reports_do_not_reverse_a_scroll(
    hass, rig, ep, stale, expected
):
    rig.send(1, ep, 5, 4)
    await rig.drain()
    rig.clock.now = 0.4
    hass.states.async_set(
        "light.group", "on", {"brightness": stale, "entity_id": ["light.a", "light.b"]}
    )
    await rig.drain()
    rig.send(2, ep, 6, 6)
    await rig.drain()
    assert [c[1] for c in rig.calls] == expected
    rig.clock.now = 2
    hass.states.async_set(
        "light.group", "on", {"brightness": 100, "entity_id": ["light.a", "light.b"]}
    )
    await rig.drain()
    rig.send(3)
    await rig.drain()
    assert rig.calls[-1][1] == 108


async def test_off_echo_does_not_restart_at_first_step(hass, rig):
    hass.states.async_set("light.group", "off")
    await rig.drain()
    for n in range(1, 5):
        rig.clock.now = n * 0.3
        rig.send(n, node=n)
        await rig.drain()
    assert [c[1] for c in rig.calls] == [8, 15, 23, 31]


async def test_toggle_supersedes_unsent_brightness(rig):
    rig.send(1)
    await rig.drain()
    rig.clock.now = 0.03
    rig.send(2, 1, 5, 3)
    rig.send(3, 3, 1)
    rig.send(4, 3, 3)
    rig.send(5, 3, 6, 1)
    await rig.drain()
    rig.clock.now = 0.4
    rig.flush()
    await rig.drain()
    assert [c[0] for c in rig.calls] == ["turn_on", "toggle"]


async def test_slow_service_serializes_four_wheels_and_keeps_latest(hass, rig):
    release = asyncio.Event()
    started = asyncio.Event()
    values = []

    async def slow(call):
        values.append(call.data["brightness"])
        started.set()
        await release.wait()

    hass.services.async_register("light", "turn_on", slow)
    rig.send(1)
    await asyncio.wait_for(started.wait(), 1)
    try:
        for node in (2, 3, 4):
            rig.clock.now += 0.3
            rig.send(1, node=node)
            await asyncio.sleep(0)
        assert values == [136]
    finally:
        release.set()
        await rig.drain()
    assert values == [136, 159]


async def test_both_directions_clamp_and_reverse_without_repeating_limits(rig):
    for i, ep in enumerate([1, 1, 2, 2, 2, 2, 1]):
        rig.clock.now = 0.3 * i
        rig.send(i, ep, 6, [18, 1, 1, 18, 18, 1, 1][i])
        await rig.drain()
    assert [c[1] for c in rig.calls] == [255, 247, 110, 3, 11]


async def test_continuous_scroll_leads_and_flushes_during_input(rig):
    # 22 ordered detents on four devices over 420 ms. No end-of-scroll wait.
    for i in range(22):
        rig.clock.now = round(i * 0.02, 3)
        rig.flush()
        rig.send(i, 1, 6, 1, node=i % 4 + 1)
        await rig.drain()
        if i == 0:
            assert rig.calls[0][1] == 136
        if i == 10:
            assert [c[1] for c in rig.calls] == [136, 197]
    assert [c[1] for c in rig.calls] == [136, 197, 255]
    assert not rig.timers


@pytest.mark.parametrize(
    ("configured", "notches", "expected"),
    [(0, 1, 0), (0.1, 1, 0.1), (0.2, 1, 0.18), (0.2, 3, 0.18), (0.2, 14, 0.2)],
)
async def test_wheel_brightness_fades_from_the_leading_edge(
    rig, configured, notches, expected
):
    binding = rig.coordinator._bindings[1, "channel", 1]
    binding._transition = configured
    rig.send(1, 1, 6, notches)
    await rig.drain()
    assert rig.fades == [expected]
    assert rig.calls[0][1] == round(128 + notches * 7.65)
    rig.clock.now = 0.4
    rig.send(2, 2, 6, notches)
    await rig.drain()
    assert rig.fades == [expected, expected]
    assert rig.calls[-1][1] == 128


@pytest.mark.parametrize(("ep", "final"), [(1, 205), (2, 51)])
async def test_coalesced_single_notches_fade_without_extra_calls(rig, ep, final):
    for index in range(10):
        rig.clock.now = index * 0.1
        rig.flush()
        await rig.drain()
        rig.send(index + 1, ep, 6, 1)
        await rig.drain()
        if index == 0:
            assert len(rig.calls) == 1
    rig.clock.now = 1.2
    rig.flush()
    await rig.drain()
    assert rig.calls[-1][1] == final
    assert rig.fades == [0.18] * len(rig.calls)
    assert 1 < len(rig.calls) < 10
    assert not rig.timers


async def test_fade_has_time_to_finish_and_a_reversal_can_cancel_a_pending_value(rig):
    rig.send(1, 1, 6, 14)
    await rig.drain()
    assert rig.fades == [0.2]
    rig.clock.now = 0.02
    rig.send(2, 2, 6, 2)
    rig.clock.now = 0.18
    rig.flush()
    await rig.drain()
    assert len(rig.calls) == 1
    rig.clock.now = 0.2
    rig.flush()
    await rig.drain()
    assert [c[1] for c in rig.calls] == [235, 220]
    rig.clock.now = 0.21
    rig.send(3, 1, 6, 1)
    rig.send(4, 2, 6, 1)
    rig.clock.now = 0.4
    rig.flush()
    await rig.drain()
    assert len(rig.calls) == 2


async def test_reordered_boundary_does_not_steal_new_credit(rig):
    rig.send(1)
    rig.send(3, 2)
    rig.send(2, 1, 6, 1)
    rig.send(4)
    rig.send(5, 1, 6, 2)
    await rig.drain()
    assert [(e[2], e[3]) for e in rig.events] == [
        ("up", 1),
        ("down", 1),
        ("up", 1),
        ("up", 1),
    ]


async def test_missing_or_invalid_numbers_do_not_poison_the_next_report(rig):
    rig.send(0)
    rig.send(0)
    for number in (None, -1, True, 2**64, "7"):
        rig.send(number, 1, 6, 1)
    rig.send(1, 2, 6, 1)
    await rig.drain()
    assert [e[2] for e in rig.events] == ["up"] * 5 + ["down"]


async def test_remove_only_resets_the_replaced_device(rig):
    rig.send(51)
    rig.send(51, node=2)
    coordinator = rig.coordinator
    old = coordinator.wheels[1]
    coordinator._on_event("node_removed", 1)
    coordinator.wheels[1] = old
    rig.send(1, 1, 6, 2)
    rig.send(51, node=2)
    rig.send(52, 1, 6, 2, node=2)
    await rig.drain()
    assert [(e[0], e[3]) for e in rig.events] == [(1, 1), (2, 1), (1, 2), (2, 1)]


async def test_manual_group_change_cancels_queued_value(hass, rig):
    rig.send(1)
    rig.send(2, 1, 5, 4)
    await rig.drain()
    hass.states.async_set(
        "light.group",
        "on",
        {"brightness": 42, "entity_id": ["light.a", "light.b"]},
        context=Context(user_id="test"),
    )
    await rig.drain()
    rig.clock.now = 0.4
    rig.flush()
    rig.send(3, 1, 6, 5)
    await rig.drain()
    assert [c[1] for c in rig.calls] == [136, 50]


@pytest.mark.parametrize("unload", [False, True])
async def test_toggle_waits_for_in_flight_service_and_cancels_queued_value(
    hass, rig, unload
):
    release = asyncio.Event()
    started = asyncio.Event()

    async def slow(_call):
        started.set()
        await release.wait()

    hass.services.async_register("light", "turn_on", slow)
    rig.send(1)
    await asyncio.wait_for(started.wait(), 1)
    try:
        rig.clock.now = 0.4
        rig.send(2, 1, 5, 4)
        rig.send(1, 3, 6, 1, node=2)
        await asyncio.sleep(0)
        assert not rig.calls
        if unload:
            rig.coordinator._detach_bindings()
    finally:
        release.set()
        await rig.drain()
    assert rig.calls == ([] if unload else [("toggle", None, "light.group")])


async def test_failed_service_releases_next_command(hass, rig):
    values = []

    async def fail_first(call):
        values.append(call.data["brightness"])
        if len(values) == 1:
            raise ValueError("test failure")

    hass.services.async_register("light", "turn_on", fail_first)
    rig.send(1)
    await rig.drain()
    rig.clock.now = 0.3
    rig.send(2)
    await rig.drain()
    assert values == [136, 136]


@pytest.mark.parametrize("disconnect", [True, False])
async def test_disconnect_or_unload_invalidates_even_an_overdue_callback(
    rig, disconnect
):
    rig.send(1)
    rig.send(2, 1, 5, 4)
    await rig.drain()
    _, due = rig.timers[0]
    if disconnect:
        rig.coordinator._on_event("__disconnected__", None)
        rig.coordinator._on_event("__connected__", None)
        rig.send(1)  # resubscription replay
    else:
        rig.coordinator._detach_bindings()
    rig.clock.now = 0.4
    due(None)
    await rig.drain()
    assert len(rig.calls) == 1 and not rig.timers
