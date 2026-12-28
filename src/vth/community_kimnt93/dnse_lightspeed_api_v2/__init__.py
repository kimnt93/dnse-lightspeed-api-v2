"""DNSE OpenAPI (Lightspeed API v2) for vth: a sandbox account and a live account, both read only.

``dnse-lightspeed-api-v2-sandbox`` reads an account on DNSE's sandbox, ``dnse-lightspeed-api-v2``
a real one. What each request looks like is in ``_dnse/``, a copy of ``shared/dnse/`` of
EquitySI/vth-community; this package adds the two classes, their sign-in steps, the list of requests
each may send and the words of the event stream.
"""

from .live import DnseLightspeedApiV2
from .sandbox import DnseLightspeedApiV2Sandbox

__all__ = ["DnseLightspeedApiV2", "DnseLightspeedApiV2Sandbox"]
