# tests/test_user_pages.py
# CrossWatch - Independent Profile and Hub routes
# Copyright (c) 2025-2027 CrossWatch / Cenodude
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import ui_frontend
from api import authOidcAPI
from cw_platform.access_policy import start_page, start_page_choice
from cw_platform.profile_preferences import clean_user_preferences


@pytest.mark.parametrize("is_admin,write", [(True, True), (False, True), (False, False)])
def test_profile_and_hub_have_independent_routes(is_admin, write):
    user = {"is_admin": is_admin, "username": "pascal", "permissions": {"write": write}}
    app = FastAPI()

    @app.middleware("http")
    async def identity(request, call_next):
        request.state.cw_user = user
        return await call_next(request)

    ui_frontend.register_ui_root(app)
    client = TestClient(app)
    profile = client.get("/profile")
    hub = client.get("/hub")
    assert profile.status_code == hub.status_code == 200
    assert profile.headers["cache-control"] == hub.headers["cache-control"] == "no-store"
    assert 'data-cw-page="profile"' in profile.text
    assert 'data-cw-page="hub"' in hub.text
    assert 'id="profile-settings-avatar"' in profile.text
    assert 'id="settings-datetime"' in profile.text
    assert 'id="profile-hero"' not in profile.text
    assert 'id="profile-panel-account"' not in hub.text
    assert 'data-profile-tab="account"' not in hub.text
    assert 'id="profile-airing"' in hub.text
    for script in ("overview-profile", "dashboard-widgets", "view-cache", "playing-card", "activity"):
        assert f"/{script}.js" not in profile.text
        assert f"/{script}.js" in hub.text
    if not is_admin:
        assert client.get("/", follow_redirects=False).headers["location"] == "/hub"
        assert client.get("/?view=watchlist", follow_redirects=False).headers["location"] == "/hub#watchlist"
        assert client.get("/?view=playback_progress", follow_redirects=False).headers["location"] == "/hub#playback"


@pytest.mark.parametrize("path", ["/profile", "/hub"])
def test_both_user_pages_require_login(monkeypatch, path):
    from api import appAuthAPI

    monkeypatch.setattr(appAuthAPI, "auth_required", lambda cfg: False)
    app = FastAPI()
    ui_frontend.register_ui_root(app)
    response = TestClient(app).get(path, follow_redirects=False)
    assert response.status_code == 302
    assert response.headers["location"] == "/login"


@pytest.mark.parametrize("destination,expected", [
    ("/profile#account", "/profile#account"),
    ("/profile?linked=oidc#linked", "/profile?linked=oidc#linked"),
    ("/hub#collection", "/hub#collection"),
    ("/", "/hub"),
    ("/#settings", "/hub"),
])
def test_managed_oidc_returns_to_account_or_hub(destination, expected):
    assert authOidcAPI._login_destination(destination, {"is_admin": False}) == expected
    assert authOidcAPI._login_destination(destination, {"is_admin": True}) == destination


def test_managed_access_accepts_both_pages():
    import crosswatch

    user = {"is_admin": False, "permissions": {"write": False}}
    assert crosswatch._non_admin_permission_allowed(user, "/profile")
    assert crosswatch._non_admin_permission_allowed(user, "/hub")


FULL = {"write": True, "dashboard": True}
NO_DASHBOARD = {"write": True, "dashboard": False}
READ_ONLY = {"write": False, "dashboard": True}
MONITOR = {"monitor": True, "write": True, "dashboard": True}


def _user(is_admin, picked=None, permissions=None):
    preferences = clean_user_preferences({"start_page": picked} if picked else None)
    return {"is_admin": is_admin, "username": "pascal", "permissions": permissions or FULL, "preferences": preferences}


def _client(user):
    app = FastAPI()

    @app.middleware("http")
    async def identity(request, call_next):
        request.state.cw_user = user
        return await call_next(request)

    ui_frontend.register_ui_root(app)
    return TestClient(app)


@pytest.mark.parametrize("user,page,choice", [
    (None, "main", False),
    (_user(True), "main", True),
    (_user(True, "hub"), "hub", True),
    (_user(False), "hub", True),
    (_user(False, "main"), "main", True),
    (_user(False, "main", NO_DASHBOARD), "hub", False),
    (_user(False, "main", READ_ONLY), "hub", False),
    (_user(False, "main", MONITOR), "hub", False),
])
def test_start_page_follows_the_choice_only_where_sync_is_allowed(user, page, choice):
    assert start_page(user) == page
    assert start_page_choice(user) is choice


@pytest.mark.parametrize("value", ["settings", "//evil.example", "", None, 1])
def test_unknown_start_page_is_ignored(value):
    assert "start_page" not in clean_user_preferences({"start_page": value})


def test_admin_start_page_is_marked_on_the_shell_so_direct_links_keep_working():
    default = _client(_user(True)).get("/", follow_redirects=False)
    hub = _client(_user(True, "hub")).get("/", follow_redirects=False)
    assert default.status_code == hub.status_code == 200
    assert 'data-cw-start-page="hub"' not in default.text
    assert 'data-cw-start-page="hub"' in hub.text


@pytest.mark.parametrize("user,path,location", [
    (_user(False), "/", "/hub"),
    (_user(False), "/?main=1", None),
    (_user(False, "main"), "/", None),
    (_user(False, "main", NO_DASHBOARD), "/", "/hub"),
    (_user(False, "main", READ_ONLY), "/?main=1", "/hub"),
])
def test_managed_start_page(user, path, location):
    response = _client(user).get(path, follow_redirects=False)
    assert response.headers.get("location") == location
    assert response.status_code == (302 if location else 200)
    assert 'data-cw-start-page="hub"' not in response.text


@pytest.mark.parametrize("user,selected", [
    (_user(True), "main"), (_user(True, "hub"), "hub"), (_user(False), "hub"), (_user(False, "main"), "main"),
    (_user(False, "main", NO_DASHBOARD), None), (_user(False, "main", READ_ONLY), None),
])
def test_start_page_setting_is_offered_only_with_a_real_choice(user, selected):
    html = _client(user).get("/profile").text
    if selected is None:
        assert 'id="profile-pref-start-page"' not in html
        return
    select = html.split('id="profile-pref-start-page"', 1)[1].split("</select>", 1)[0]
    assert f'<option value="{selected}" selected>' in select
    assert select.count(" selected>") == 1


@pytest.mark.parametrize("user,expected", [
    (_user(False, "main"), "/"), (_user(False), "/hub"), (_user(False, "main", NO_DASHBOARD), "/hub"),
])
def test_single_sign_on_opens_the_start_page(user, expected):
    assert authOidcAPI._login_destination("/", user) == expected
