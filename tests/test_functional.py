"""The package as a person has it: installed by name from a catalog, two accounts added, read and
followed, orders on the sandbox, then removed. Each step is a new Python process on a scratch home
(``walk.py``)."""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
import tomllib
from pathlib import Path
from typing import Any

import pytest
from test_stream import POSITION, QUOTE, order
from venue import Venue
from walk import PACKAGE, PLUGIN

from vth.community_kimnt93.dnse_lightspeed_api_v2.reads import Side

ROOT = Path(__file__).resolve().parents[1]
FOLDER = f"connector/{PLUGIN}"
SIDES = pytest.mark.parametrize(
    ("side", "demo_only"),
    [("LIVE", False), ("SANDBOX", False), ("SANDBOX", True)],
    ids=["live", "sandbox", "sandbox-in-demo-only-mode"],
)


def _support_url() -> str:
    (line,) = re.findall(r"^support_url: (\S+)$", (ROOT / "README.md").read_text("utf-8"), re.M)
    return str(line)


def _git(repo: Path, *args: str) -> str:
    who = ["-c", "user.name=t", "-c", "user.email=t@example.test"]
    done = subprocess.run(
        ["git", *who, *args], cwd=repo, capture_output=True, text=True, check=True, timeout=60
    )
    return done.stdout.strip()


class Home:
    """A scratch home, a scratch catalog that lists this package, and an empty folder for pip."""

    def __init__(self, path: Path) -> None:
        self.path, self.repo = path, path / "catalog"
        self.asked = {name: str(path / name) for name in ("repo", "home", "site", "cache")}
        self.asked["repo"] = str(self.repo)
        for name in ("home", "site"):
            (path / name).mkdir()
        entry = self.repo / FOLDER
        entry.mkdir(parents=True)
        ignore = shutil.ignore_patterns("__pycache__", "*.egg-info")
        shutil.copytree(ROOT / "src", entry / "src", ignore=ignore)
        for name in ("pyproject.toml", "README.md", "LICENSE"):
            shutil.copy(ROOT / name, entry / name)
        _git(self.repo, "init", "-q", "-b", "main")
        _git(self.repo, "add", "-A")
        _git(self.repo, "commit", "-q", "-m", "release")
        (self.repo / "index.json").write_text(
            json.dumps(self._index(_git(self.repo, "rev-parse", "HEAD")))
        )

    def _index(self, commit: str) -> dict[str, Any]:
        manifest = tomllib.loads((ROOT / "pyproject.toml").read_text("utf-8"))
        version = manifest["project"]["version"]
        owner, name = PLUGIN.split("/")
        line = {
            "id": PACKAGE, "kind": "connector", "owner": owner, "name": name, "package": PACKAGE,
            "title": "DNSE Lightspeed API v2", "tier": "community", "latest": version,
            "versions": [{"version": version, "commit": commit, "yanked": False}],
            "summary": "Reads a DNSE account.", "tags": ["vth-community"], "license": "MIT",
            "support_url": _support_url(),
            "hosts": [f"https://{host}" for host in manifest["tool"]["vth"]["hosts"]],
        }  # fmt: skip
        return {
            "schema": "vth.plugin.catalog.v3", "revision": 1,
            "generated_at": "2026-12-28T00:00:00Z", "entries": [line],
        }  # fmt: skip

    def run(self, do: str, *, demo_only: bool = False, **asked: Any) -> Any:
        env = {
            **{k: v for k, v in os.environ.items() if not k.startswith("VT_")},
            "HOME": str(self.path / "home"), "VT_HOME": self.asked["home"],
            "PYTHONPATH": os.pathsep.join(
                [self.asked["site"], str(ROOT / "tests"), *filter(None, [os.environ.get("PYTHONPATH")])]
            ),
            "PYTHONDONTWRITEBYTECODE": "1",
        }  # fmt: skip
        if demo_only:
            env["VT_DEMO_ONLY"] = "1"
        done = subprocess.run(
            [sys.executable, "-P", str(ROOT / "tests" / "walk.py"),
             json.dumps({**self.asked, "do": do, **asked})],
            capture_output=True, text=True, timeout=180, env=env, cwd=self.path,
        )  # fmt: skip
        assert done.returncode == 0, done.stderr[-3000:]
        return json.loads(done.stdout.splitlines()[-1])


@pytest.fixture(scope="module")
def installed(tmp_path_factory: pytest.TempPathFactory) -> Home:
    home = Home(tmp_path_factory.mktemp("functional"))
    done = home.run("install")
    assert (done["status"], done["after"]["version"]) == ("changed", "2.1.2"), done
    return home


def test_the_form_of_each_connector(installed: Home) -> None:
    forms = installed.run("forms")
    steps = {
        name: [
            (step["id"], [field["name"] for field in step["fields"]]) for step in form["auth_steps"]
        ]
        for name, form in forms.items()
    }
    key = ("credentials", ["api_key", "api_secret"])
    assert steps == {
        "dnse-lightspeed-api-v2": [key, ("complete", [])],
        "dnse-lightspeed-api-v2-sandbox": [
            key, ("otp", ["otp_type", "passcode"]), ("complete", []),
        ],
    }  # fmt: skip
    orders = {
        name: form["capabilities"].get("supports_orders", True) for name, form in forms.items()
    }
    assert orders == {"dnse-lightspeed-api-v2": False, "dnse-lightspeed-api-v2-sandbox": True}


@SIDES
def test_add_sign_in_read_follow_and_remove(installed: Home, side: str, demo_only: bool) -> None:
    live = side == "LIVE"
    messages = [order(100), POSITION, *([QUOTE] if live else [])]
    said = installed.run("use", demo_only=demo_only, side=side, messages=messages, quote=live)
    assert said["class"].startswith("vth.community_kimnt93.dnse_lightspeed_api_v2.")
    assert said["account"]["environment"] == side
    assert said["steps"] == ([None] if live else ["otp", None])
    assert said["snapshot"]["currency"] == "VND" and float(said["snapshot"]["cash"]) > 0
    held = [row["symbol"] for row in said["snapshot"]["positions"]]
    assert held == (["ACB", "HPG"] if live else ["ACB"])
    assert said["open"] == [said["waiting"]] and said["fills"] == [f"{said['order']}-100"]
    assert (said["quote"] is not None) is live
    assert said["instruments"] == ("no error" if live else "CONNECTOR_CONFIG")
    followed = said["stream"]
    sandbox = "" if live else "sb-"
    assert followed["addresses"] == [Venue(Side[side]).connector().stream_url()]
    assert followed["actions"] == ["auth", "subscribe", "pong"] and followed["skipped"] == 0
    account = ["order.STOCK.json", "position.STOCK.json"]
    market = ["top_price.G1.json", "security_definition.G1.json"]
    assert followed["channels"] == account + (market if live else [])
    assert set(followed["fills"]) == {
        f"{said['order']}-100"
    }  # the one DNSE lists; none of an event
    methods = ["GET"] if live else ["GET", "POST"]  # the POST is the one-time code
    assert said["requests"] == [f"{name} https://{sandbox}openapi.dnse.com.vn" for name in methods]
    assert said["accounts"] == []


@pytest.mark.parametrize(
    ("demo_only", "prices"),
    [(False, True), (True, True), (False, False)],
    ids=["any-account", "demo-only-mode", "as-the-sandbox-answers"],
)
def test_order_on_the_sandbox(
    installed: Home, demo_only: bool, prices: bool, tmp_path: Path
) -> None:
    """With ``prices`` DNSE gives the price of a fill, as its document says, and vth keeps the fill. As the
    sandbox answers it gives none: vth shows the fill without a price and keeps nothing."""
    home = str(tmp_path / "home")
    said = installed.run("trade", demo_only=demo_only, home=home, live=not demo_only, prices=prices)
    assert said["before the code"] == ["CONNECTOR_AUTH_REQUIRED"] * 2
    assert said["steps"] == ["otp", None] and said["orders before the code"] == 0
    assert said["first"] == ["PENDING", False]
    assert said["states"] == [
        [["one", "PENDING", "0"]], [["one", "NEW", "0"]], [["one", "PARTIALLY_FILLED", "100"]], [],
    ]  # fmt: skip
    one, three = ["one", "300", "25000"], ["three", "300", "25000"]
    assert said["fills"] == ([[one], [one]] if prices else [[], []])
    assert said["again"] == [True, True]
    if not prices:
        assert said["shown"] == [["one", "300", None, None], ["three", "300", None, None]]
    assert said["cancel an open one"] == "no error" and said["open after it"] == []
    code, text = said["cancel a filled one"]
    assert code == "ORDER_UNKNOWN" and "is FILLED at DNSE, not cancelable" in text
    assert said["all fills"] == ([one, three] if prices else [])
    assert (said["halted"], said["requests of the halted one"]) == ("CONNECTOR_HALTED", 0)
    if not demo_only:
        assert said["live"] == ["CONNECTOR_HALTED"] * 2
        assert said["requests of the live orders"] == 0
    account = "sb-openapi.dnse.com.vn/accounts/0000000001/orders"
    assert said["requests"] == [
        "POST sb-openapi.dnse.com.vn/registration/trading-token",
        f"POST {account}", f"POST {account}", f"DELETE {account}/1002", f"POST {account}",
    ]  # fmt: skip
    assert said["live methods"] == ([] if demo_only else ["GET"])


def test_zz_remove_the_plugin(installed: Home) -> None:
    done = installed.run("remove")
    assert (done["status"], done["after"]) == ("changed", None), done
    assert installed.run("forms") == {}
