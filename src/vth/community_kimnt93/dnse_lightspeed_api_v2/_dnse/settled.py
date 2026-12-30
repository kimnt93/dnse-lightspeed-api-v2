"""What a read of the fills keeps of an order, what it waits for, and when (DNO-R10 to R19, R21).

In doubt an order is asked again. A settled order alone is kept: it is final, its fills add up and it
did not change for ``GRACE``. The order list is read every time and decides: an order is answered from
here only while its line of the list is the one it had.

``KEPT`` is in memory only and one for the process, because vth's web app makes a new connector for each
command. This module sends nothing, reads no clock, writes no file and logs nothing.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from decimal import Decimal
from typing import TYPE_CHECKING, Any, Final, NamedTuple

from vector_trading.connectors.models import Environment, Fill, OrderStatus

from . import wire

if TYPE_CHECKING:
    from collections.abc import Iterable, Sequence

__all__ = [
    "GRACE", "KEPT", "Account", "Kept", "Read", "adds_up", "can_have_fills", "is_old", "is_settled",
    "moment", "order_of", "read_of",
]  # fmt: skip

#: How long the last change of a final order must be over: DNSE may tell of a fill that much later.
GRACE: Final = timedelta(minutes=2)
#: DNSE's ``Date`` has whole seconds: a time that is this far ahead of it is now.
_NOW: Final = timedelta(seconds=1)
#: The accounts that are kept at the same time; the one that was read the longest ago goes.
MAX_ACCOUNTS: Final = 64
_FINAL: Final = frozenset(
    {OrderStatus.FILLED, OrderStatus.CANCELED, OrderStatus.REJECTED, OrderStatus.EXPIRED}
)
#: The fields of the list that are kept; ``averagePrice`` is ``None`` when the list has none.
_LINE: Final = (
    "id", "createdDate", "modifiedDate", "orderStatus", "side", "symbol", "quantity", "price",
    "fillQuantity", "averagePrice",
)  # fmt: skip

#: DNSE's number of an order with its creation time: the number alone may come again on another day.
Order = tuple[str, str]


class Account(NamedTuple):
    """Whose orders they are: two accounts, two keys and two environments never share one."""

    environment: Environment
    #: A digest of the API key, never the key.
    key: str
    number: str


class _Settled(NamedTuple):
    line: tuple[str, ...]
    fills: tuple[Fill, ...]


def order_of(row: dict[str, Any]) -> Order:
    """Which order a line of the list is about."""
    return str(row.get("id")), str(row.get("createdDate"))


def _line_of(row: dict[str, Any]) -> tuple[str, ...]:
    """The kept fields as DNSE wrote them: ``100`` and ``"100"`` are two lines."""
    return tuple(repr(row.get(name)) for name in _LINE)


def moment(value: Any) -> datetime | None:
    """A time of DNSE, or ``None`` when it cannot be read."""
    try:
        return wire.parse_time(value)
    except (ValueError, OverflowError):
        return None


def _is_final(row: dict[str, Any]) -> bool:
    """Whether the order is finished: filled, cancelled, rejected or expired."""
    return wire.map_status(row.get("orderStatus")) in _FINAL


def can_have_fills(row: dict[str, Any]) -> bool:
    """Whether the list says that shares of the order were filled, by its quantity or its state."""
    filled = wire.dec(row.get("fillQuantity", 0), "fillQuantity")
    return filled > 0 or wire.map_status(row.get("orderStatus")) is OrderStatus.FILLED


def is_old(row: dict[str, Any], at: datetime | None) -> bool:
    """Whether the order is final and its last change was at least ``GRACE`` before ``at``."""
    changed = moment(row.get("modifiedDate"))
    return _is_final(row) and changed is not None and at is not None and at - changed >= GRACE


def _is_new(time: datetime | None, at: datetime | None) -> bool:
    """Whether ``time`` is less than ``GRACE`` before ``at``, DNSE's clock, so that a read waits.

    Nothing is waited for when one of the two is not known, or when ``time`` is in the future: each
    wait has an end.
    """
    return time is not None and at is not None and -_NOW <= at - time < GRACE


def adds_up(row: dict[str, Any], fills: Iterable[Fill]) -> bool:
    """Whether ``fills`` are all that the list says of the finished order in ``row``."""
    return sum((fill.qty for fill in fills), Decimal(0)) == wire.listed_quantity(row)


def _has_its_price(
    fill: Fill, row: dict[str, Any], detail: dict[str, Any] | None, environment: Environment
) -> bool:
    """Whether ``fill`` has a price or, on the sandbox, comes from an order without one (DNO-R21).

    The price is unknown only while neither the list nor the detail names one: a price of 0 is named.
    """
    if fill.price is not None:
        return fill.price > 0
    return (
        environment is Environment.SANDBOX
        and detail is not None
        and row.get("averagePrice") is None
        and detail.get("averagePrice") is None
    )


def is_settled(
    row: dict[str, Any],
    detail: dict[str, Any] | None,
    fills: Sequence[Fill],
    at: datetime | None,
    environment: Environment,
) -> bool:
    """Whether ``fills``, read at ``at`` on DNSE's clock, are all that the order in ``row`` will have.

    They add up, the list names the whole quantity of a filled order as filled, and each has its price
    (``_has_its_price``). ``detail`` is the order's detail when DNSE lists no executions. The caller
    made sure that both reads describe the same order (DNO-R1).
    """
    filled, ordered = (wire.dec(row.get(name, 0), name) for name in ("fillQuantity", "quantity"))
    whole = wire.map_status(row.get("orderStatus")) is OrderStatus.FILLED
    return (
        is_old(row, at)
        and (filled == ordered if whole else filled <= ordered)
        and adds_up(row, fills)
        and all(_has_its_price(fill, row, detail, environment) for fill in fills)
    )


class Read(NamedTuple):
    """What a read of the fills has of one order."""

    fills: tuple[Fill, ...]
    #: The order is finished and its fills are not all there: the page names it.
    short: bool = False
    #: The page holds only fills from before this time, because the read waits for a later one.
    ends: datetime | None = None
    #: Whether the difference to DNSE's clock was known.
    clock: bool = True


def read_of(
    row: dict[str, Any], detail: dict[str, Any] | None, fills: tuple[Fill, ...], at: datetime | None
) -> Read:
    """What of ``fills`` a page may hold at ``at``, DNSE's clock, and what it waits for.

    ``row`` is the order's row of the order book, which decides, and ``detail`` its detail when DNSE
    lists no executions. A finished order whose fills do not add up is waited for from its creation on
    (DNO-R14, DNO-R15); one that only the detail calls finished is, too (DNO-R18). An execution above
    what the list names of an open order is held back (DNO-R19). Each for less than ``GRACE``.
    """
    known = at is not None
    if _is_final(row) or detail is not None:
        finished = row if detail is None or _is_final(row) else detail
        if not _is_final(finished) or adds_up(row, fills):
            return Read(fills, clock=known)
        waits = _is_new(moment(finished.get("modifiedDate")), at)
        return Read(fills, True, moment(row.get("createdDate")) if waits else None, known)
    named = wire.listed_quantity(row)
    held = [fill for fill in fills if wire.running_total(fill) > named and _is_new(fill.at, at)]
    ends = min((fill.at for fill in held), default=None)
    return Read(tuple(fill for fill in fills if fill not in held), False, ends, known)


class Kept:
    """The settled orders of each account. Reads of several tasks and threads may use it at once.

    It needs no lock. An order is given back only to a read whose own list has the kept line, and each
    step takes a copy or changes one entry. What two reads at the same time do to each other is at most
    that an order is not kept, and it is then read as one that never was.

    An account holds no more orders than the lists that were read last, because an order that is not
    in the list goes, and there are at most ``MAX_ACCOUNTS`` accounts.
    """

    def __init__(self) -> None:
        self._accounts: dict[Account, dict[Order, _Settled]] = {}

    def compare(
        self, account: Account, rows: Iterable[dict[str, Any]]
    ) -> tuple[dict[Order, tuple[Fill, ...]], set[str]]:
        """The fills of each kept order that ``rows``, the whole list, has as it was, and the numbers
        of the ones that are dropped now, because their line changed or is gone."""
        lines = {order_of(row): _line_of(row) for row in rows}
        before = self._accounts.get(account, {}).copy()
        same = {order: one for order, one in before.items() if lines.get(order) == one.line}
        fills = {order: one.fills for order, one in same.items()}
        self._accounts.pop(account, None)  # it is the last one that was read now
        self._accounts[account] = same
        for oldest in list(self._accounts)[:-MAX_ACCOUNTS]:
            self._accounts.pop(oldest, None)
        return fills, {number for number, _ in before.keys() - fills.keys()}

    def keep(self, account: Account, row: dict[str, Any], fills: Iterable[Fill]) -> None:
        """Keep an order that ``is_settled``, with its line and its fills as they were read."""
        orders = self._accounts.get(account)
        if orders is not None:
            orders[order_of(row)] = _Settled(_line_of(row), tuple(fills))


#: What this process keeps, for every connector of this package.
KEPT = Kept()
