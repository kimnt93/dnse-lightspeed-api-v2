"""`kimnt93-dnse-sandbox`: the DNSE OpenAPI sandbox (UAT), read only.

What it does: it signs GET requests with the account's API key and secret and sends them to
the DNSE sandbox host only (``guard.SANDBOX_HOST``): the sub-accounts, the cash balance, the
positions, today's orders and their fills, the listed stocks and the latest quote.

What it refuses, before any request is built:

- any environment but SANDBOX, and any base URL that is not the sandbox host (``guard``);
- ``submit`` and ``cancel``: it sends no order and cancels none;
- the OTP and trading-token requests: it never asks DNSE for a trading token, which only order
  entry needs;
- any request that is not a GET to the sandbox host, checked on the request and again in the
  transport (``guard.GuardTransport``).

The signing rule, the error mapping and the parsers of DNSE answers are the core's
(``vector_trading.connectors.venues.dnse.wire``), so this package adds only the guard and the
read-only flow.
"""

from __future__ import annotations

import logging
import uuid
from datetime import datetime
from decimal import Decimal
from email.utils import format_datetime
from typing import TYPE_CHECKING, Any, ClassVar, Final
from urllib.parse import quote as url_quote

import httpx
from vector_trading.connectors.base import Connector, normalize_base_url
from vector_trading.connectors.errors import (
    AuthRequired,
    ConnectorConfigError,
    ConnectorError,
    VenueUnavailable,
)
from vector_trading.connectors.models import (
    AccountSnapshot,
    AuthKind,
    AuthStep,
    Capabilities,
    Check,
    ConnectorConfig,
    Constraints,
    Environment,
    FieldKind,
    FieldSpec,
    Fill,
    FillsPage,
    Instrument,
    OrderAck,
    OrderRequest,
    OrderState,
    OrderType,
    Quote,
    TimeInForce,
)
from vector_trading.connectors.venues.dnse import wire

from .guard import (
    SANDBOX_HOST,
    SANDBOX_URL,
    GuardTransport,
    refusal,
    require_read,
    require_request,
    require_sandbox_url,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping

__all__ = ["DnseSandboxReadOnly"]

logger = logging.getLogger(__name__)

#: The ``version`` header DNSE asks for (the core's DNSE connector sends the same).
API_VERSION: Final = "2026-07-23"
FILLS_PAGE_SIZE: Final = 50
_ORDERS_PAGE_SIZE: Final = 100
_INSTRUMENTS_PAGE_SIZE: Final = 100
_TIMEOUT: Final = httpx.Timeout(30.0, read=60.0)

CREDENTIAL_FIELDS: Final = (
    FieldSpec(
        name="api_key",
        label="API key",
        kind=FieldKind.TEXT,
        placeholder="DNSE sandbox (UAT) API key",
        help="The API key DNSE issued for its sandbox (UAT). A production key does not work "
        "here.",
    ),
    FieldSpec(
        name="api_secret",
        label="API secret",
        kind=FieldKind.SECRET,
        help="The secret paired with the key; it signs every request and is never sent.",
    ),
)

CREDENTIALS_STEP: Final = AuthStep(
    id="credentials",
    kind=AuthKind.CREDENTIALS,
    title="DNSE sandbox API key",
    description="Enter the DNSE sandbox (UAT) API key and secret. The connector signs "
    "GET /accounts to check them. It asks for no OTP and no trading token: it is read only.",
    fields=CREDENTIAL_FIELDS,
)

COMPLETE_STEP: Final = AuthStep(
    id="complete",
    kind=AuthKind.COMPLETE,
    title="Read only",
    description="The key is accepted. The connector reads the sandbox account; it sends no "
    "order.",
)


class DnseSandboxReadOnly(Connector):
    """DNSE OpenAPI cash equities on the sandbox (UAT) host, read only: test money, no order."""

    id: ClassVar[str] = "kimnt93-dnse-sandbox"
    name: ClassVar[str] = "DNSE sandbox, read only"
    version: ClassVar[str] = "1.0.0"
    description: ClassVar[str] = (
        "DNSE OpenAPI sandbox (UAT), read only: balances, positions, orders, fills, stocks and "
        "quotes through signed GET requests. It sends no order and refuses any other host."
    )
    contract_revision: ClassVar[int] = 2
    fields: ClassVar[tuple[FieldSpec, ...]] = CREDENTIAL_FIELDS
    auth_steps: ClassVar[tuple[AuthStep, ...]] = (CREDENTIALS_STEP, COMPLETE_STEP)
    capabilities: ClassVar[Capabilities] = Capabilities(
        markets=("hose", "hnx", "upcom"),
        order_types=(OrderType.LIMIT,),
        tifs=(TimeInForce.DAY,),
        environments=(Environment.SANDBOX,),
        supports_cancel=False,
        supports_partial_fill=False,
        supports_stream=False,
        supports_quote=True,
        instrument_source="venue",
        notes="Read only: submit and cancel refuse and nothing is sent. SANDBOX only: the DNSE "
        "UAT host, fixed in code. Reads the STOCK market type: balances, positions, today's "
        "NORMAL orders and their fills, the listed stocks and the G1 quote.",
    )
    hosts: ClassVar[Mapping[Environment, tuple[str, ...]]] = {
        Environment.SANDBOX: (SANDBOX_HOST,)
    }
    base_urls: ClassVar[Mapping[Environment, str]] = {Environment.SANDBOX: SANDBOX_URL}

    def __init__(
        self,
        config: ConnectorConfig,
        http: httpx.AsyncClient | None = None,
        clock: Callable[[], datetime] | None = None,
        *,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        if isinstance(config, ConnectorConfig):
            if config.environment is not Environment.SANDBOX:
                raise refusal(f"the account is {Environment(config.environment).value}")
            require_sandbox_url(normalize_base_url(config.base_url) or SANDBOX_URL)
        super().__init__(config, http, clock)
        self._client: httpx.AsyncClient | None = http
        self._owns_client = http is None
        self._inner = transport
        self._key: str | None = None
        self._secret: str | None = None
        self._account_no: str | None = None

    # ---------------------------------------------------------------- the one request path

    @property
    def _account_key(self) -> str:
        return f"{self.id}:{self.config.account}"

    def _credentials(self) -> tuple[str, str]:
        key = self._key or self.config.fields.get("api_key")
        secret = self._secret or self.config.fields.get("api_secret")
        if not key or not secret:
            raise AuthRequired(
                self.auth_steps[0],
                message=f"account '{self._account_key}' has no API key and secret. Run "
                f"'vth connectors auth {self._account_key}'.",
            )
        return key, secret

    def _http_client(self) -> httpx.AsyncClient:
        self.require_connected()
        assert self._client is not None  # noqa: S101 - connect() sets it
        return self._client

    def _clean(self, value: Any) -> str | None:
        """A venue string with the account's secret and key removed, at most 200 characters."""
        if value is None:
            return None
        text = str(value)
        for secret in (self._secret, self._key, *self.config.fields.values()):
            if secret:
                text = text.replace(secret, "***")
        return text[:200]

    async def _get(
        self,
        path: str,
        *,
        params: Mapping[str, Any] | None = None,
        context: wire.Context = wire.Context.SIGNED_READ,
    ) -> Any:
        """One signed GET to the sandbox; the decoded body, or a core error. Nothing else."""
        method = "GET"
        require_read(method)
        key, secret = self._credentials()
        now = self.now()
        date_value = format_datetime(now, usegmt=True)
        nonce = uuid.uuid4().hex
        signature = wire.sign(secret, method, path, date_value, nonce)
        headers = self.request_headers(
            {
                "X-API-Key": key,
                wire.DATE_HEADER: date_value,
                "X-Signature": (
                    f'Signature keyId="{key}",algorithm="{wire.ALGORITHM}",'
                    f'headers="(request-target) {wire.DATE_HEADER.lower()}",'
                    f'signature="{signature}",nonce="{nonce}"'
                ),
                "version": self.config.options.get("api_version", API_VERSION),
            }
        )
        client = self._http_client()
        request = client.build_request(
            method,
            path,
            params={k: str(v) for k, v in (params or {}).items()},
            headers=headers,
        )
        require_request(request)
        try:
            response = await client.send(request, follow_redirects=False)
        except httpx.TimeoutException:
            raise VenueUnavailable(
                f"DNSE sandbox timed out for account '{self._account_key}'. Retry later.",
                retry_after=1.0,
            ) from None
        except httpx.TransportError:
            raise VenueUnavailable(
                f"DNSE sandbox could not be reached for account '{self._account_key}'. Check "
                "the network and retry.",
                retry_after=1.0,
            ) from None
        payload: Any = None
        if response.content:
            try:
                payload = wire.loads(response.content)
            except ValueError:
                payload = None
        if response.is_success:
            return payload
        code = self._clean(payload.get("code")) if isinstance(payload, dict) else None
        message = self._clean(payload.get("message")) if isinstance(payload, dict) else None
        logger.info("dnse sandbox GET failed: HTTP %s %s", response.status_code, code or "-")
        raise wire.map_error(
            status=response.status_code,
            code=code,
            venue_message=message,
            context=context,
            account=self._account_key,
            retry=wire.retry_after(response.headers, now),
        )

    async def _account_no_or_fetch(self) -> str:
        if self._account_no is None:
            self._account_no = self._pick_account(await self._get("/accounts"))
        return self._account_no

    def _pick_account(self, payload: Any) -> str:
        accounts = payload.get("accounts") if isinstance(payload, dict) else None
        ids = [
            str(item["id"])
            for item in accounts or []
            if isinstance(item, dict) and item.get("id") is not None
        ]
        wanted = self.config.options.get("account_no")
        if wanted:
            if wanted not in ids:
                raise ConnectorConfigError(
                    f"option 'account_no' of account '{self._account_key}' is not a sub-account "
                    "of this API key. Use one of the ids listed by GET /accounts.",
                    field="account_no",
                )
            return wanted
        if not ids:
            raise ConnectorConfigError(
                f"the DNSE sandbox key of account '{self._account_key}' lists no sub-account.",
                field="account_no",
            )
        return ids[0]

    # ---------------------------------------------------------------- lifecycle

    async def connect(self) -> None:
        """Open the guarded HTTP client; idempotent. Sends nothing."""
        if self.connected:
            return
        if self._client is None:
            self._client = httpx.AsyncClient(
                base_url=SANDBOX_URL,
                transport=GuardTransport(self._inner),
                timeout=_TIMEOUT,
                follow_redirects=False,
            )
            self._owns_client = True
        self._mark_connected()

    async def close(self) -> None:
        """Close the client it opened; idempotent."""
        if self._owns_client and self._client is not None:
            await self._client.aclose()
            self._client = None
        self._mark_disconnected()

    async def auth(self, inputs: dict[str, str]) -> AuthStep | None:
        """The one credentials step: sign GET /accounts; then complete. No OTP is ever sent."""
        self.require_connected()
        pending = self.next_step()
        if pending is None or pending.kind is AuthKind.COMPLETE:
            return None
        key = (inputs.get("api_key") or "").strip()
        secret = inputs.get("api_secret") or ""
        if not key or not secret:
            raise ConnectorConfigError(
                "the credentials step needs api_key and api_secret.",
                field="api_key" if not key else "api_secret",
            )
        self._key, self._secret, self._account_no = key, secret, None
        try:
            payload = await self._get("/accounts", context=wire.Context.CREDENTIALS)
        except ConnectorError:
            self._key = self._secret = None
            raise
        self._account_no = self._pick_account(payload)
        self._mark_authenticated()
        return None

    async def refresh(self) -> bool:
        """Nothing to refresh: the signed reads need no session token."""
        return self.authenticated

    # ---------------------------------------------------------------- reference data

    async def instruments(self) -> list[Instrument]:
        """Every HOSE, HNX and UPCoM stock the sandbox lists, sorted by symbol."""
        self.require_connected()
        return await self._instruments({"securityGroupId": "ST"})

    async def _instruments(self, query: dict[str, str]) -> list[Instrument]:
        found: dict[str, Instrument] = {}
        page = 1
        while True:
            payload = await self._get(
                "/market/instruments",
                params={**query, "limit": _INSTRUMENTS_PAGE_SIZE, "page": page},
            )
            rows = payload.get("data") if isinstance(payload, dict) else None
            for row in rows or []:
                item = wire.instrument(row)
                if item is not None:
                    found[item.symbol] = item
            total = payload.get("total", 0) if isinstance(payload, dict) else 0
            if not rows or page * _INSTRUMENTS_PAGE_SIZE >= int(total):
                break
            page += 1
        return [found[symbol] for symbol in sorted(found)]

    async def instrument(self, symbol: str) -> Instrument:
        """One stock, from the per-symbol ``/market/instruments`` read."""
        self.require_connected()
        for item in await self._instruments({"symbol": symbol}):
            if item.symbol == symbol:
                return item
        raise ConnectorConfigError(
            f"instrument '{symbol}' is not a HOSE, HNX or UPCoM stock listed by the DNSE "
            "sandbox. Call instruments() for the available symbols.",
            field="symbol",
        )

    async def constraints(self, symbol: str) -> Constraints:
        """Tick, lot and quantity limits of one stock."""
        return Constraints.from_instrument(await self.instrument(symbol))

    async def quote(self, symbol: str, *, at: datetime | None = None) -> Quote | None:
        """The latest G1 bid and ask of one stock, in VND."""
        self.require_connected()
        stamp = at if at is not None else self.now()
        payload = await self._get(
            f"/price/{url_quote(symbol, safe='')}/quotes/latest", params={"boardId": "G1"}
        )
        return wire.parse_quote(symbol, payload, at=stamp)

    # ---------------------------------------------------------------- the account

    async def account(self) -> AccountSnapshot:
        """Cash and equity in VND and the STOCK positions at DNSE's mark.

        Buying power is the available cash: the venue's own figure needs a loan package and a
        price, which an order would choose; this connector places none.
        """
        self.require_authenticated()
        account_no = await self._account_no_or_fetch()
        balances = await self._get(f"/accounts/{account_no}/balances")
        stock = balances.get("stock") if isinstance(balances, dict) else None
        if not isinstance(stock, dict):
            raise VenueUnavailable(
                f"DNSE sandbox returned no stock balance for account '{self._account_key}'. "
                "Retry later."
            )
        listed = await self._get(
            f"/accounts/{account_no}/positions", params={"marketType": "STOCK"}
        )
        rows = listed.get("positions") if isinstance(listed, dict) else None
        positions = tuple(p for p in (wire.position(row) for row in rows or []) if p is not None)
        cash = wire.dec(stock.get("availableCash", 0), "availableCash")
        total_cash = wire.dec(stock.get("totalCash", 0), "totalCash")
        debt = wire.dec(stock.get("totalDebt", 0), "totalDebt")
        holdings = sum(
            (p.market_value for p in positions if p.market_value is not None), Decimal("0")
        )
        return AccountSnapshot(
            account_id=self._account_key,
            environment=self.config.environment,
            currency="VND",
            cash=cash,
            equity=total_cash + holdings - debt,
            buying_power=cash,
            positions=positions,
            at=self.now(),
        )

    async def _order_book(self) -> list[dict[str, Any]]:
        account_no = await self._account_no_or_fetch()
        rows: list[dict[str, Any]] = []
        page = 0
        while True:
            payload = await self._get(
                f"/accounts/{account_no}/orders",
                params={
                    "marketType": "STOCK",
                    "orderCategory": "NORMAL",
                    "pageIndex": page,
                    "pageSize": _ORDERS_PAGE_SIZE,
                },
            )
            listed = payload.get("orders") if isinstance(payload, dict) else None
            rows.extend(row for row in listed or [] if isinstance(row, dict))
            pages = int(payload.get("totalPages", 1)) if isinstance(payload, dict) else 1
            page += 1
            if not listed or page >= pages:
                return rows

    @staticmethod
    def _client_id(venue_order_id: str) -> str:
        return f"dnse-{venue_order_id}"

    async def open_orders(self) -> list[OrderState]:
        """Today's NORMAL STOCK orders still open, oldest first (placed elsewhere: it places
        none)."""
        self.require_authenticated()
        states = [
            wire.order_state(row, self._client_id(str(row.get("id"))), self._clean)
            for row in await self._order_book()
        ]
        still_open = [state for state in states if wire.is_open(state.status)]
        return sorted(still_open, key=lambda s: (s.updated_at, s.venue_order_id or ""))

    async def fills_since(self, cursor: str | None) -> FillsPage:
        """Fills of today's orders strictly after ``cursor`` (``dnse1|<at>|<fill id>``)."""
        self.require_authenticated()
        after = wire.parse_cursor(cursor) if cursor is not None else None
        account_no = await self._account_no_or_fetch()
        fills: list[Fill] = []
        for row in await self._order_book():
            if wire.dec(row.get("fillQuantity", 0), "fillQuantity") <= 0:
                continue
            venue_order_id = str(row.get("id"))
            payload = await self._get(
                f"/accounts/{account_no}/executions/{url_quote(venue_order_id, safe='')}",
                params={"marketType": "STOCK", "orderCategory": "NORMAL"},
            )
            if isinstance(payload, dict):
                fills.extend(wire.parse_fills(payload, self._client_id(venue_order_id)))
        ordered = sorted(fills, key=wire.fill_key)
        if after is not None:
            ordered = [fill for fill in ordered if wire.fill_key(fill) > after]
        page = ordered[:FILLS_PAGE_SIZE]
        if not page:
            return FillsPage((), cursor)
        return FillsPage(tuple(page), wire.fills_cursor(page[-1]))

    # ---------------------------------------------------------------- refused: no order

    async def submit(self, order: OrderRequest) -> OrderAck:
        """Refused: this connector is read only. Nothing is built or sent."""
        raise refusal("it sends no order")

    async def cancel(self, client_order_id: str) -> None:
        """Refused: this connector is read only. Nothing is built or sent."""
        raise refusal("it cancels no order")

    # ---------------------------------------------------------------- doctor

    async def doctor(self) -> list[Check]:
        """The host, the mode and the key. Only the key check sends a request (GET /accounts)."""
        self.require_connected()
        checks = [
            Check(
                name="host",
                ok=True,
                detail=f"requests go to {SANDBOX_URL} only, as GET",
            ),
            Check(
                name="read_only",
                ok=True,
                detail="submit and cancel refuse; no OTP or trading token is requested",
            ),
        ]
        fix = f"Run 'vth connectors auth {self._account_key}' with a DNSE sandbox key."
        try:
            self._credentials()
        except AuthRequired:
            checks.append(Check("credentials", False, "no API key and secret yet", fix))
            return checks
        try:
            self._account_no = self._pick_account(
                await self._get("/accounts", context=wire.Context.CREDENTIALS)
            )
        except ConnectorError as error:
            checks.append(Check("credentials", False, f"GET /accounts failed: {error.code}", fix))
        else:
            checks.append(Check("credentials", True, "the sandbox accepted the signed GET"))
        return checks
