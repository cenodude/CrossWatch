# tests/test_plex_client_identity.py
# CrossWatch - Plex device identity stays the same across processes
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
CLIENT_KEYS = ("CW_PLEX_CID", "PLEX_CLIENT_IDENTIFIER", "X_PLEX_CLIENT_IDENTIFIER")

SCRIPT = """
import json, sys, uuid
uuid._node = int(sys.argv[1])
import requests

sent = []

def send(self, request, **kwargs):
    sent.append(dict(request.headers))
    response = requests.Response()
    response.status_code = 200
    response.url = request.url
    response.request = request
    response._content = b'<MediaContainer machineIdentifier="server" version="1.43"/>'
    return response

requests.Session.send = send
from providers.sync import _mod_PLEX as plex
from plexapi.myplex import MyPlexAccount

plex.PLEXClient._post_connect_user_scope = lambda self, token: None
block = {"server_url": "http://plex.invalid:32400", "pms_token": "pms", "account_token": "account"}
if sys.argv[2]:
    block["client_id"] = sys.argv[2]
plex.PLEXModule({"plex": block})
assert sent
account = MyPlexAccount.__new__(MyPlexAccount)
account._token = "account"
sent.append(account._headers())
print(json.dumps(sent))
"""


def plex_requests(config, node, client_id=""):
    env = {key: value for key, value in os.environ.items()
           if key not in CLIENT_KEYS and not key.startswith("PLEXAPI_")}
    env.update(CONFIG_BASE=str(config), PYTHONPATH=str(ROOT))
    result = subprocess.run([sys.executable, "-c", SCRIPT, str(node), client_id], cwd=ROOT, env=env,
                            capture_output=True, text=True, timeout=60)
    assert result.returncode == 0, result.stderr
    return json.loads(result.stdout.splitlines()[-1])


def identities(requests):
    return {request["X-Plex-Client-Identifier"] for request in requests}


def test_new_processes_keep_the_stored_client_id(tmp_path):
    first = plex_requests(tmp_path, 1)
    second = plex_requests(tmp_path, 2)
    stored = (tmp_path / ".cw_state" / "id" / "plex_client_id.txt").read_text("utf-8").strip()

    assert identities(first) == identities(second) == {stored}
    for request in first + second:
        assert request["X-Plex-Product"] == "CrossWatch"
        assert request["X-Plex-Device-Name"] == "CrossWatch"


def test_configured_client_id_reaches_plexapi_requests(tmp_path):
    assert identities(plex_requests(tmp_path, 1, "crosswatch-configured")) == {"crosswatch-configured"}
