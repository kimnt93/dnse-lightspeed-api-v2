"""`kimnt93-dnse-sandbox`: a broker connector for the DNSE OpenAPI sandbox, read only.

`DnseSandboxReadOnly` (``connector.py``) reads the sandbox account through signed GET requests;
``guard.py`` holds the one host it may reach and refuses every other request, every order and
every cancel before anything is sent.
"""

from __future__ import annotations

from .connector import DnseSandboxReadOnly
from .guard import SANDBOX_HOST, SANDBOX_URL

__all__ = ["SANDBOX_HOST", "SANDBOX_URL", "DnseSandboxReadOnly"]
