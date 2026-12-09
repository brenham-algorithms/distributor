"""
Tests for the ProjectX entrypoint's connection management.

These run the real signalrcore hub, transport, protocol and callback code. Only the
network is faked: negotiation, the websocket client, login, and Redis. Server
behaviour (handshake, pings, trades, closing the socket) is simulated by feeding raw
SignalR JSON frames to the transport, so the tests also check the assumptions the
entrypoint makes about signalrcore.
"""

import importlib.util
import json
import logging
import pathlib
import sys
from types import ModuleType, SimpleNamespace
from typing import Any, Dict, List

import pytest
from signalrcore.hub.base_hub_connection import BaseHubConnection
from signalrcore.hub.negotiation import AvailableTransport
from signalrcore.transport.websockets.websocket_transport import WebsocketTransport
from signalrcore.types import HttpTransportType, HubProtocolEncoding

RS = chr(0x1E)
ENTRYPOINT = pathlib.Path(__file__).parent.parent / "entrypoints" / "projectx.py"


def load_entrypoint() -> ModuleType:
    # entrypoints/ is not a package, so load the script by path
    spec = importlib.util.spec_from_file_location("projectx_entrypoint", ENTRYPOINT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


class FakeClock:
    def __init__(self) -> None:
        self.now = 1000.0

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds


class FakeSocket:
    """Stands in for signalrcore's WebSocketClient."""

    def __init__(self, on_close: Any) -> None:
        self.sent: List[Any] = []
        self.closed = False
        self.on_close = on_close

    def connect(self) -> None:
        pass

    def send(self, message: Any, opcode: int = 0x1) -> None:
        if self.closed:
            raise OSError("socket closed")
        self.sent.append(message)

    def close(self) -> None:
        # Like websocket-client, report the close back to the transport
        self.closed = True
        self.on_close()

    def dispose(self) -> None:
        self.closed = True

    def is_connection_closed(self) -> bool:
        return self.closed


class FakeRedis:
    def __init__(self) -> None:
        self.published: List[tuple] = []
        self.fail = False

    def publish(self, channel: str, message: str) -> None:
        if self.fail:
            raise ConnectionError("redis down")
        self.published.append((channel, json.loads(message)))

    def close(self) -> None:
        pass


class Harness:
    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.px = load_entrypoint()
        self.clock = FakeClock()
        self.px.t = self.clock  # type: ignore[attr-defined]
        self.logins: List[float] = []
        self.login_fails = False
        self.redis = FakeRedis()
        self.sockets: Dict[int, FakeSocket] = {}

        harness = self

        def login(subscriber: Any) -> None:
            harness.logins.append(harness.clock.now)
            if harness.login_fails:
                raise RuntimeError("HTTP 429 Too Many Requests")
            subscriber.jwt_token = f"jwt-{len(harness.logins)}"

        def negotiate(hub: BaseHubConnection) -> Any:
            transport = AvailableTransport(
                HttpTransportType.web_sockets, [HubProtocolEncoding.text]
            )
            return SimpleNamespace(
                available_transports=[transport],
                negotiate_version=1,
                get_id=lambda: "connection-id",
            )

        def create_client(transport: WebsocketTransport) -> FakeSocket:
            socket = FakeSocket(transport.on_socket_close)
            harness.sockets[id(transport)] = socket
            return socket

        monkeypatch.setattr(self.px.ProjectXSubscriber, "_login", login)
        monkeypatch.setattr(BaseHubConnection, "_negotiate", negotiate)
        monkeypatch.setattr(WebsocketTransport, "create_client", create_client)
        monkeypatch.setattr(self.px.redis, "Redis", lambda **kwargs: self.redis)

        params = self.px.ProjectXSubscriberParams(
            base_url="https://api.example",
            market_hub_base_url="https://rtc.example/hubs/market",
            user_hub_base_url="https://rtc.example/hubs/user",
            username="user",
            api_key="key",
            contract_ids=["CON.F.US.MES.Z26", "CON.F.US.MNQ.Z26"],
            account_ids=[1, 2],
            redis_host="localhost",
            redis_port=6379,
        )
        self.sub = self.px.ProjectXSubscriber(logging.getLogger("test"), params)
        self.stopped: List[Any] = []
        monkeypatch.setattr(
            self.sub, "_stop_hub", lambda name, hub: self.stopped.append(hub)
        )

    def start_hubs(self) -> None:
        self.sub._rebuild("market")
        self.sub._rebuild("user")

    def socket(self, hub: Any) -> FakeSocket:
        return self.sockets[id(hub.transport)]

    def sent_targets(self, hub: Any) -> List[str]:
        targets = []
        for raw in self.socket(hub).sent:
            data = json.loads(raw.rstrip(RS))
            if "target" in data:
                targets.append(data["target"])
        return targets

    # Server behaviour, as raw SignalR JSON frames

    def handshake(self, hub: Any) -> None:
        hub.transport.on_socket_open()
        hub.transport.on_message(None, "{}" + RS)

    def ping(self, hub: Any) -> None:
        hub.transport.on_message(None, json.dumps({"type": 6}) + RS)

    def send_trades(self, hub: Any, contract_id: str, trades: List[dict]) -> None:
        frame = {
            "type": 1,
            "target": "GatewayTrade",
            "arguments": [contract_id, trades],
        }
        hub.transport.on_message(None, json.dumps(frame) + RS)

    def server_close(self, hub: Any) -> None:
        self.socket(hub).closed = True
        hub.transport.on_socket_close()

    def advance(self, seconds: float, ping_every: Any = None) -> None:
        """Step the clock in watchdog intervals, optionally with server pings."""
        steps = int(seconds // self.px.WATCHDOG_INTERVAL_SECONDS)
        for _ in range(steps):
            self.clock.now += self.px.WATCHDOG_INTERVAL_SECONDS
            for hub in ping_every or []:
                self.ping(hub)
            self.sub._check_hub("market")
            self.sub._check_hub("user")

    def close(self) -> None:
        for state in self.sub._hubs.values():
            if state.hub is not None and state.hub.transport is not None:
                state.hub.transport.connection_checker.stop()


@pytest.fixture
def h(monkeypatch: pytest.MonkeyPatch):
    harness = Harness(monkeypatch)
    yield harness
    harness.close()


def trade(seq: int, price: float = 7000.0) -> dict:
    return {
        "symbolId": "F.US.MES",
        "price": price,
        "timestamp": f"2026-12-08T22:00:{seq % 60:02d}+00:00",
        "type": 0,
        "volume": 1,
        "seq": seq,
    }


def test_hub_is_built_without_automatic_reconnect(h):
    h.start_hubs()
    for hub in (h.sub.market_hub, h.sub.user_hub):
        assert hub.transport.reconnection_handler is None
        assert hub.transport.connection_checker.keep_alive_interval == 10


def test_open_subscribes_and_starts_keep_alive_pings(h):
    h.start_hubs()
    market, user = h.sub.market_hub, h.sub.user_hub
    assert h.sent_targets(market) == []

    h.handshake(market)
    h.handshake(user)

    assert h.sent_targets(market) == ["SubscribeContractTrades"] * 2
    assert (
        h.sent_targets(user)
        == ["SubscribeAccounts"]
        + [
            "SubscribeOrders",
            "SubscribePositions",
            "SubscribeTrades",
        ]
        * 2
    )
    assert market.transport.connection_checker.running
    assert user.transport.connection_checker.running


def test_trades_are_published_one_message_per_trade(h):
    h.start_hubs()
    h.handshake(h.sub.market_hub)
    h.send_trades(h.sub.market_hub, "CON.F.US.MES.Z26", [trade(1), trade(2)])

    assert [c for c, _ in h.redis.published] == ["ticks:CON.F.US.MES.Z26"] * 2
    assert [m["seq"] for _, m in h.redis.published] == [1, 2]


def test_server_close_does_not_reconnect_inside_signalrcore(h):
    h.start_hubs()
    market = h.sub.market_hub
    h.handshake(market)
    sockets_before = len(h.sockets)

    h.server_close(market)

    assert market.transport.is_disconnected()
    assert len(h.sockets) == sockets_before  # no reconnect attempt by the library
    assert not market.transport.connection_checker.running
    assert h.sub._hubs["market"].closed


def test_closed_hub_is_rebuilt_at_next_check_with_fresh_login(h):
    h.start_hubs()
    old = h.sub.market_hub
    h.handshake(old)
    h.handshake(h.sub.user_hub)
    h.advance(60, ping_every=[old, h.sub.user_hub])  # stable
    logins = len(h.logins)

    h.server_close(old)
    h.sub._check_hub("market")

    new = h.sub.market_hub
    assert new is not old
    assert len(h.logins) == logins + 1
    assert old in h.stopped
    assert new.auth_function() == f"jwt-{len(h.logins)}"

    h.handshake(new)
    assert h.sent_targets(new) == ["SubscribeContractTrades"] * 2


def test_replaced_hub_callbacks_are_ignored(h):
    h.start_hubs()
    old, user = h.sub.market_hub, h.sub.user_hub
    h.handshake(old)
    h.handshake(user)

    # Replaced for silence, so its socket is still open while it is being stopped
    h.advance(65, ping_every=[user])
    new = h.sub.market_hub
    assert new is not old and not h.socket(old).closed
    h.handshake(new)
    sent_before = list(h.socket(new).sent)

    # A late trade, open or close from the old hub changes nothing
    h.send_trades(old, "CON.F.US.MES.Z26", [trade(99)])
    old.transport._on_open()
    h.server_close(old)

    assert h.socket(new).sent == sent_before
    assert h.redis.published == []
    assert not h.sub._hubs["market"].closed
    assert h.sub.market_hub is new


def test_failed_rebuilds_back_off_exponentially_to_the_cap(h):
    h.login_fails = True
    h.start_hubs()
    h.advance(600)

    # Both hubs fail in step, so each attempt time appears twice
    times = sorted(set(h.logins))
    gaps = [b - a for a, b in zip(times, times[1:])]
    assert gaps[:6] == [5, 10, 20, 40, 60, 60]
    assert all(g == 60 for g in gaps[4:])


def test_no_resubscribe_storm_when_server_keeps_closing(h):
    h.start_hubs()
    user = h.sub.user_hub
    h.handshake(user)
    h.handshake(h.sub.market_hub)

    # The server closes every new connection right after it opens, for 5 minutes
    subscribes = 0
    for _ in range(60):
        current = h.sub.user_hub
        if current.transport.is_connected():
            subscribes += h.sent_targets(current).count("SubscribeAccounts")
            h.server_close(current)
        h.advance(5)
        if h.sub.user_hub is not current:
            h.handshake(h.sub.user_hub)

    # Backoff caps attempts at roughly one a minute, not one a second
    assert subscribes <= 10


def test_backoff_resets_after_a_stable_connection(h):
    h.login_fails = True
    h.start_hubs()
    h.advance(300)
    assert h.sub._hubs["market"].failures > 4

    h.login_fails = False
    h.advance(60)
    market, user = h.sub.market_hub, h.sub.user_hub
    h.handshake(market)
    h.handshake(user)
    h.advance(60, ping_every=[market, user])
    assert h.sub._hubs["market"].failures == 0

    logins = len(h.logins)
    h.server_close(market)
    h.sub._check_hub("market")
    assert len(h.logins) == logins + 1  # immediate, not after the old backoff


def test_hub_that_never_completes_handshake_is_rebuilt(h):
    h.start_hubs()
    hub = h.sub.market_hub
    h.handshake(h.sub.user_hub)
    h.advance(25, ping_every=[h.sub.user_hub])
    assert h.sub.market_hub is hub
    h.advance(5, ping_every=[h.sub.user_hub])
    assert h.sub.market_hub is not hub
    assert h.sub.user_hub.transport.is_connected()


def test_pings_keep_a_quiet_hub_alive_and_silence_rebuilds_it(h):
    h.start_hubs()
    market, user = h.sub.market_hub, h.sub.user_hub
    h.handshake(market)
    h.handshake(user)

    h.advance(3600, ping_every=[market, user])  # an hour of a closed market
    assert h.sub.market_hub is market and h.sub.user_hub is user

    h.advance(55, ping_every=[user])
    assert h.sub.market_hub is market
    h.advance(10, ping_every=[user])
    assert h.sub.market_hub is not market
    assert h.sub.user_hub is user


def test_handler_exception_does_not_escape_to_signalrcore(h):
    h.start_hubs()
    h.handshake(h.sub.market_hub)
    h.redis.fail = True
    h.send_trades(h.sub.market_hub, "CON.F.US.MES.Z26", [trade(1)])
    h.redis.fail = False
    h.send_trades(h.sub.market_hub, "CON.F.US.MES.Z26", [trade(2)])
    assert [m["seq"] for _, m in h.redis.published] == [2]


def test_seq_logging_flags_resent_trades_after_resubscribe(h, caplog):
    caplog.set_level(logging.INFO, logger="test")
    h.start_hubs()
    market = h.sub.market_hub
    h.handshake(market)
    h.send_trades(market, "CON.F.US.MES.Z26", [trade(s) for s in range(100, 110)])

    after_subscribe = [r for r in caplog.messages if "after subscribe" in r]
    assert len(after_subscribe) == 5
    assert "seq=100 last_seq=None" in after_subscribe[0]

    caplog.clear()
    h.send_trades(market, "CON.F.US.MES.Z26", [trade(105)])
    assert any("trade seq repeat" in m and "seq=105" in m for m in caplog.messages)

    # Reconnect; the server resends the last trades
    caplog.clear()
    h.server_close(market)
    h.advance(5)
    h.handshake(h.sub.market_hub)
    h.send_trades(h.sub.market_hub, "CON.F.US.MES.Z26", [trade(108), trade(109)])
    resent = [m for m in caplog.messages if "after subscribe" in m]
    assert len(resent) == 2
    assert all("(seq repeat)" in m and "last_seq=109" in m for m in resent)

    # Diagnostic only: resent trades are still published
    assert [m["seq"] for _, m in h.redis.published][-2:] == [108, 109]


def test_shutdown_unsubscribes_and_stops_connected_hubs(h):
    calls = {"n": 0}

    def sleep(seconds: float) -> None:
        calls["n"] += 1
        if calls["n"] == 1:
            h.handshake(h.sub.market_hub)
            h.handshake(h.sub.user_hub)
            return
        raise KeyboardInterrupt

    h.clock.sleep = sleep  # type: ignore[method-assign]
    h.sub.start()

    assert h.sent_targets(h.sub.market_hub)[-2:] == ["UnsubscribeContractTrades"] * 2
    assert "UnsubscribeAccounts" in h.sent_targets(h.sub.user_hub)
    assert h.sub.market_hub.transport.is_disconnected()
    assert h.sub.user_hub.transport.is_disconnected()
