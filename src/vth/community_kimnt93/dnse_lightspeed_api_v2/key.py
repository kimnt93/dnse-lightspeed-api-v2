"""The sign-in with the key and the secret alone: no one-time code, no trading token, no order."""

from __future__ import annotations

from dataclasses import replace
from typing import TYPE_CHECKING, Any, ClassVar, NoReturn

from vector_trading.connectors.errors import ORDERS_REFUSED, AccountHalted
from vector_trading.connectors.models import AuthKind, AuthStep

from ._dnse.base import CREDENTIALS_STEP
from .reads import DnseReads

if TYPE_CHECKING:
    from collections.abc import Mapping
    from datetime import datetime

    from vector_trading.connectors.models import Check, OrderAck, OrderRequest

    from ._dnse.wire import TradingSession

__all__ = ["KeySignIn"]

_SIGNED_IN = AuthStep(
    id="complete",
    kind=AuthKind.COMPLETE,
    title="Signed in",
    description="DNSE accepted the key. The account is read only: no order is sent from here.",
)


class KeySignIn(DnseReads):
    """One step; a new process signs in again with the stored key. It takes no order."""

    auth_steps: ClassVar[tuple[AuthStep, ...]] = (CREDENTIALS_STEP, _SIGNED_IN)

    async def auth(self, inputs: dict[str, str]) -> AuthStep | None:
        """One step: DNSE accepts the signed ``GET /accounts``, and the account is signed in."""
        self.require_connected()
        pending = self.next_step()
        if pending is None or pending.kind is AuthKind.COMPLETE:
            return None
        await self._auth_credentials(inputs)
        self._mark_authenticated()
        return None

    def _require_token(self) -> TradingSession:
        """There is no trading token here."""
        self._refuse_orders()

    def _require_session(self) -> None:
        """A read needs the sign-in alone."""
        self.require_authenticated()

    def restore_session(self, values: Mapping[str, Any], expires_at: datetime) -> bool:
        """Nothing is stored but the key, and a stored token is never taken."""
        return False

    def drop_session(self) -> None:
        """There is no session to drop: the core signs in again with the stored key."""

    def _refuse_orders(self) -> NoReturn:
        raise AccountHalted(
            f"connector '{self.id}' reads the account only. Nothing was sent. Use DNSE's own "
            "app to place or cancel an order.",
            reason=ORDERS_REFUSED,
        )

    def require_order_session(self) -> None:
        """No session is one for orders."""
        self._refuse_orders()

    async def check_order(self, order: OrderRequest) -> None:
        """Refused as ``submit`` is; nothing is read and nothing is sent."""
        self._refuse_orders()

    async def submit(self, order: OrderRequest) -> OrderAck:
        """Refused; nothing is sent."""
        self._refuse_orders()

    async def check_cancel(self, client_order_id: str) -> None:
        """Refused as ``cancel`` is; nothing is read and nothing is sent."""
        self._refuse_orders()

    async def cancel(self, client_order_id: str) -> None:
        """Refused; nothing is sent."""
        self._refuse_orders()

    async def doctor(self) -> list[Check]:
        """The checks of the shared flow without those of the one-time code and the token;
        ``permissions`` speaks of reading."""
        return [
            replace(
                check,
                detail="a DNSE sub-account is available to read" if check.ok else check.detail,
                fix="Open a sub-account at DNSE.",
            )
            if check.name == "permissions"
            else check
            for check in await super().doctor()
            if check.name not in ("otp_method", "trading_token")
        ]
