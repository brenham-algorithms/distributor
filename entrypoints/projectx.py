import argparse
import json
import logging
import threading
import time as t
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional

import redis
import yaml
from projectx_client import Auth
from pydantic import BaseModel
from signalrcore.hub_connection_builder import HubConnectionBuilder
from signalrcore.messages.message_type import MessageType


class ProjectXSubscriberParams(BaseModel):
    base_url: str
    market_hub_base_url: str
    user_hub_base_url: str
    username: str
    api_key: str
    contract_ids: List[str]
    account_ids: List[int]
    redis_host: str
    redis_port: int

    @classmethod
    def load_from_config(cls, args) -> "ProjectXSubscriberParams":
        with open(args.config, "r") as f:
            raw = yaml.safe_load(f) or {}

        data = raw.get("projectx", {})

        return cls(
            base_url=data.get("base_url"),
            market_hub_base_url=data.get("market_hub_base_url"),
            user_hub_base_url=data.get("user_hub_base_url"),
            username=data.get("username"),
            api_key=data.get("api_key"),
            contract_ids=data.get("contract_ids", []),
            account_ids=data.get("account_ids", []),
            redis_host=data.get("redis_host"),
            redis_port=data.get("redis_port"),
        )


# If a connected hub receives nothing (events or server keep-alive pings) for this
# long, it is presumed dead (e.g. a half-open socket) and rebuilt. The server pings
# about every 15s, so this is two missed pings.
STALE_AFTER_SECONDS = 30
# A hub that has not completed its handshake this long after start() is rebuilt.
CONNECT_TIMEOUT_SECONDS = 30
WATCHDOG_INTERVAL_SECONDS = 5
# Client keep-alive ping interval, so the server doesn't time out a quiet connection
KEEP_ALIVE_SECONDS = 10
# Delay before rebuild attempt n (after the first, which is immediate) doubles from
# the base up to the cap. A hub that stays connected this long resets the count.
BACKOFF_BASE_SECONDS = 5
BACKOFF_MAX_SECONDS = 60
STABLE_AFTER_SECONDS = 60
# Trades to log, per contract, after each market subscription
LOG_TRADES_AFTER_SUBSCRIBE = 5


@dataclass
class _HubState:
    hub: Any = None
    started_at: float = 0.0
    opened_at: Optional[float] = None
    closed: bool = False
    last_message: float = 0.0
    failures: int = 0
    next_attempt: float = 0.0


class ProjectXSubscriber:
    """
    Reconnects are owned by the watchdog, not signalrcore. signalrcore's automatic
    reconnect reuses the hub URL, whose JWT expires, so after a server-side disconnect
    it retried with a stale token (401s) and resubscribed on every brief reconnect
    until ProjectX rate-limited us (429s). Instead, a hub that closes, fails to
    connect, or goes silent is replaced by a new one built after a fresh login, with
    exponential backoff between attempts. Callbacks from a replaced hub are ignored.
    """

    def __init__(
        self,
        logger: logging.Logger,
        params: ProjectXSubscriberParams,
    ):
        self.logger = logger
        self.params = params
        self.contract_ids = params.contract_ids
        self.account_ids = params.account_ids

        # Redis

        self.redis = redis.Redis(host=params.redis_host, port=params.redis_port, db=0)

        # State
        self._stopping = False
        self._hubs: Dict[str, _HubState] = {"market": _HubState(), "user": _HubState()}

        # Highest trade seq seen per contract, and trades left to log after the
        # last market subscription. Diagnostic only: nothing is dropped yet.
        self._last_seq: Dict[str, int] = {}
        self._log_trades: Dict[str, int] = {}

    @property
    def market_hub(self):
        return self._hubs["market"].hub

    @property
    def user_hub(self):
        return self._hubs["user"].hub

    def start(self):
        self._rebuild("market")
        self._rebuild("user")
        try:
            while True:
                t.sleep(WATCHDOG_INTERVAL_SECONDS)
                self._check_hub("market")
                self._check_hub("user")
        except KeyboardInterrupt:
            self._stopping = True
            self.logger.info("shutting down")

            try:
                # Unsubscribe market hub
                if self._hubs["market"].opened_at is not None:
                    for contract_id in self.contract_ids:
                        self.market_hub.send(
                            "UnsubscribeContractTrades",
                            [contract_id],
                        )

                # Unsubscribe user hub
                if self._hubs["user"].opened_at is not None:
                    self.user_hub.send("UnsubscribeAccounts", [])
                    for account_id in self.account_ids:
                        self.user_hub.send("UnsubscribeOrders", [account_id])
                        self.user_hub.send("UnsubscribePositions", [account_id])
                        self.user_hub.send("UnsubscribeTrades", [account_id])
            except Exception:
                self.logger.exception("error unsubscribing")

            for state in self._hubs.values():
                if state.hub is not None:
                    state.hub.stop()
            self.redis.close()

    # Connection management

    def _login(self):
        self.jwt_token = Auth(
            base_url=self.params.base_url,
            username=self.params.username,
            api_key=self.params.api_key,
        ).login()

    def _build_hub(self, name: str, url: str, events: Dict[str, Callable]):
        builder = (
            HubConnectionBuilder()
            .with_url(
                f"{url}?access_token={self.jwt_token}",
                options={
                    "access_token_factory": lambda: self.jwt_token,
                    "headers": {},
                    "verify_ssl": True,
                },
            )
            .configure_logging(logging.WARNING)
        )
        # No with_automatic_reconnect (see the class docstring); it is also what
        # sets this, so set it directly
        builder.keep_alive_interval = KEEP_ALIVE_SECONDS
        hub = builder.build()
        state = self._hubs[name]

        def current() -> bool:
            return state.hub is hub

        for event, handler in events.items():
            hub.on(event, self._guarded(name, event, handler, current))

        # Record every inbound message, including server pings, so the watchdog
        # can tell a dead connection from a quiet market. BaseHubConnection.start()
        # hands self.on_message to the transport, so this override takes effect.
        dispatch = hub.on_message

        def on_message(messages):
            if current():
                state.last_message = t.monotonic()
            for message in messages:
                if message.type == MessageType.ping:
                    self.logger.debug(f"{name} hub: keep-alive ping received")
            dispatch(messages)

        hub.on_message = on_message

        def on_open():
            if not current():
                return
            state.opened_at = state.last_message = t.monotonic()
            # signalrcore only starts its client ping thread when automatic
            # reconnect is configured, so start it here. Once per transport.
            hub.transport.connection_checker.start()
            self.logger.info(f"{name} hub connected")
            if name == "market":
                self._subscribe_market()
            else:
                self._subscribe_user()

        def on_close():
            hub.transport.connection_checker.stop()
            if not current():
                return
            state.closed = True
            self.logger.warning(f"{name} hub disconnected")

        def on_error(error):
            if current():
                self.logger.error(f"{name} hub error: {getattr(error, 'error', error)}")

        hub.on_open(self._guarded(name, "open", lambda _: on_open(), current))
        hub.on_close(self._guarded(name, "close", lambda _: on_close(), lambda: True))
        hub.on_error(self._guarded(name, "error", on_error, current))
        return hub

    def _guarded(
        self,
        name: str,
        event: str,
        handler: Callable,
        current: Callable[[], bool],
    ) -> Callable:
        # Exceptions raised in event handlers propagate into signalrcore's
        # receive thread and kill it, so never let one escape. Events from a hub
        # that has been replaced are dropped.
        def wrapper(*args):
            if not current():
                return
            try:
                handler(args[0] if args else None)
            except Exception:
                self.logger.exception(f"{name} hub: failed to handle {event}")

        return wrapper

    def _check_hub(self, name: str):
        state = self._hubs[name]
        now = t.monotonic()

        if state.opened_at is not None and not state.closed:
            if now - state.opened_at >= STABLE_AFTER_SECONDS:
                state.failures = 0
                state.next_attempt = 0.0
            silent_for = now - state.last_message
            if silent_for < STALE_AFTER_SECONDS:
                return
            reason = f"no messages for {silent_for:.0f}s"
        elif state.closed:
            reason = "connection closed"
        elif state.hub is None:
            reason = "no connection"
        elif now - state.started_at >= CONNECT_TIMEOUT_SECONDS:
            reason = f"not connected after {now - state.started_at:.0f}s"
        else:
            return  # Still connecting

        if now < state.next_attempt:
            return
        self.logger.warning(f"{name} hub: {reason}, rebuilding connection")
        self._rebuild(name)

    def _rebuild(self, name: str):
        state = self._hubs[name]
        old_hub, state.hub = state.hub, None
        if old_hub is not None:
            # stop() joins the receive thread, which can block indefinitely on a
            # half-open socket, so don't let it stall the watchdog.
            threading.Thread(
                target=self._stop_hub, args=(name, old_hub), daemon=True
            ).start()

        now = t.monotonic()
        state.started_at = now
        state.opened_at = None
        state.closed = False
        delay = min(
            BACKOFF_BASE_SECONDS * 2 ** min(state.failures, 10), BACKOFF_MAX_SECONDS
        )
        state.next_attempt = now + delay
        state.failures += 1

        try:
            # The JWT is baked into the hub URL and expires, so get a fresh one
            self._login()
            if name == "market":
                hub = self._build_market_hub()
            else:
                hub = self._build_user_hub()
            state.hub = hub
            hub.start()
        except Exception:
            state.closed = True
            self.logger.exception(
                f"{name} hub: rebuild failed, next attempt in {delay}s"
            )

    def _stop_hub(self, name: str, hub):
        try:
            hub.stop()
        except Exception:
            self.logger.exception(f"{name} hub: error stopping old connection")

    def _build_market_hub(self):
        return self._build_hub(
            "market",
            self.params.market_hub_base_url,
            {"GatewayTrade": self._on_trade},
        )

    def _build_user_hub(self):
        return self._build_hub(
            "user",
            self.params.user_hub_base_url,
            {
                "GatewayUserOrder": self._on_order_event,
                "GatewayUserPosition": self._on_position_event,
                "GatewayUserAccount": self._on_account_event,
                "GatewayUserTrade": self._on_user_trade_event,
            },
        )

    # Market hub handlers

    def _subscribe_market(self):
        for contract_id in self.contract_ids:
            self.market_hub.send(
                "SubscribeContractTrades",
                [contract_id],
            )
            self._log_trades[contract_id] = LOG_TRADES_AFTER_SUBSCRIBE

        self.logger.info(f"subscribed to contracts: {', '.join(self.contract_ids)}")

    def _on_trade(self, args):
        if self._stopping:
            return

        contract_id, trades = args

        for trade in trades:
            self._note_seq(contract_id, trade)
            self.redis.publish(f"ticks:{contract_id}", json.dumps(trade))

        self.logger.debug(f"published {len(trades)} trades for {contract_id}")

    def _note_seq(self, contract_id: str, trade: dict):
        """
        Logs the first trades after a subscription, and any trade whose seq is not
        above the highest seen, to check whether resent trades keep their seq.
        """
        seq = trade.get("seq")
        last = self._last_seq.get(contract_id)
        repeat = seq is not None and last is not None and seq <= last
        detail = (
            f"{contract_id} seq={seq} last_seq={last} "
            f"timestamp={trade.get('timestamp')} price={trade.get('price')}"
        )
        if self._log_trades.get(contract_id, 0) > 0:
            self._log_trades[contract_id] -= 1
            self.logger.info(
                f"trade after subscribe: {detail}{' (seq repeat)' if repeat else ''}"
            )
        elif repeat:
            self.logger.warning(f"trade seq repeat: {detail}")
        if seq is not None and (last is None or seq > last):
            self._last_seq[contract_id] = seq

    # User hub handlers

    def _subscribe_user(self):
        self.user_hub.send("SubscribeAccounts", [])
        for account_id in self.account_ids:
            self.user_hub.send("SubscribeOrders", [account_id])
            self.user_hub.send("SubscribePositions", [account_id])
            self.user_hub.send("SubscribeTrades", [account_id])

        self.logger.info(
            f"subscribed to user events for accounts: "
            f"{', '.join(str(a) for a in self.account_ids)}"
        )

    def _on_order_event(self, args):
        if self._stopping:
            return

        self.redis.publish("user:orders", json.dumps(args))
        self.logger.debug(f"published order event")

    def _on_position_event(self, args):
        if self._stopping:
            return

        self.redis.publish("user:positions", json.dumps(args))
        self.logger.debug(f"published position event")

    def _on_account_event(self, args):
        if self._stopping:
            return

        self.redis.publish("user:accounts", json.dumps(args))
        self.logger.debug(f"published account event")

    def _on_user_trade_event(self, args):
        if self._stopping:
            return

        self.redis.publish("user:trades", json.dumps(args))
        self.logger.debug(f"published user trade event")


def main(args) -> None:
    logger = logging.getLogger("projectx")
    logging.basicConfig(level=getattr(logging, args.level.upper(), logging.INFO))

    params = ProjectXSubscriberParams.load_from_config(args)
    subscriber = ProjectXSubscriber(logger=logger, params=params)
    subscriber.start()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Market data feed distributor",
    )

    parser.add_argument(
        "--config", type=str, default="config.yaml", help="Config file path"
    )

    parser.add_argument(
        "--level",
        type=str,
        default="INFO",
        help="Logging level (DEBUG, INFO, WARNING, ERROR, CRITICAL)",
    )

    args = parser.parse_args()
    main(args)
