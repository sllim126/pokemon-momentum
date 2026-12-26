"""Sign-in, accounts and saved lists: the /tracking/* and /account/* routes, plus the
sign-in and admin checks every other route uses (require_tracking_user, require_admin_user).

Moved out of api.py unchanged on 2026-12-12 (api.py split, stage 2); api.py registers
`router` and imports the checks. The data itself lives in tracking_store.py (SQLite).

- Sign-in is Google only (/tracking/google_session); the old username + PIN route answers 410.
- A session token comes back as a bearer header (page scripts) or the pm_tracking_token cookie.
- Admins are the exact Google emails in POKEMON_MOMENTUM_ADMIN_USERS (.env); unset = no admins.
- Signing in here also sets the poke6s_session cookie for poke6s.com, so the store sees the
  same sign-in (storefront plan, step 9b); signing out clears it on both sites.
- /tracking/items/resolve is in catalog_routes.py: it builds rows with universe(), the
  catalog query.
"""

import json
import logging
import os

import requests
from fastapi import APIRouter, Cookie, Header, HTTPException, Request
from fastapi.responses import JSONResponse, RedirectResponse

from scripts.dashboards.tracking_store import (
    create_google_user,
    create_session,
    delete_saved_view,
    delete_session,
    delete_user,
    get_session_user,
    get_tags_for_user,
    get_user_by_username,
    list_saved_views_for_user,
    merge_tags,
    save_saved_view,
    set_tag,
)

router = APIRouter()


# Admins are matched by exact, Google-verified email. Usernames that merely start
# with an admin's name (e.g. "owner@anything") are not admins.
# The list comes only from POKEMON_MOMENTUM_ADMIN_USERS (comma-separated; set in .env and
# passed in by docker-compose.yml). Until 2026-12-12 the owner's address was the fallback
# here; now a missing setting means no admins, so admin pages lock instead of opening.
ADMIN_USERNAMES = {
    username.strip().lower()
    for username in os.getenv("POKEMON_MOMENTUM_ADMIN_USERS", "").split(",")
    if username.strip()
}


if not ADMIN_USERNAMES:
    logging.getLogger(__name__).warning(
        "POKEMON_MOMENTUM_ADMIN_USERS is not set: no one can open the admin pages."
    )


GOOGLE_CLIENT_ID = os.getenv("POKEMON_MOMENTUM_GOOGLE_CLIENT_ID", "").strip()


# One Poke6s account (storefront plan, step 9b, owner 2026-11-23): signing in here also sets
# SHARED_SESSION_COOKIE for the whole SHARED_COOKIE_DOMAIN, so poke6s.com (the store) knows who's
# signed in. Unlike pm_tracking_token (written by page scripts for this site only), the server
# sets it: HttpOnly (page scripts can't read it), Secure, SameSite=Lax. It holds the same session
# token; the store checks it against tracking_sessions read-only. Only set when the request came
# in on that domain (not on a LAN address or in tests).
SHARED_SESSION_COOKIE = "poke6s_session"


SHARED_COOKIE_DOMAIN = os.getenv("POKEMON_MOMENTUM_SHARED_COOKIE_DOMAIN", "poke6s.com").strip().lstrip(".")


SHARED_COOKIE_MAX_AGE = 180 * 24 * 3600   # SESSION_MAX_DAYS; the server still checks idle expiry


# Where the store's account page is: the hand-off below always returns here, never to a
# caller-supplied address (no open redirect).
STORE_ACCOUNT_URL = os.getenv("POKEMON_MOMENTUM_STORE_ACCOUNT_URL", "https://poke6s.com/account").strip()


STORE_HOME_URL = STORE_ACCOUNT_URL.rsplit("/account", 1)[0] + "/"


def require_tracking_user(authorization: str | None):
    """Resolve a signed-in tracking user from the bearer token used by the dashboard UI."""
    if not authorization or not authorization.lower().startswith("bearer "):
        raise HTTPException(status_code=401, detail="Missing tracking session")
    token = authorization.split(" ", 1)[1].strip()
    session_user = get_session_user(token)
    if session_user is None:
        raise HTTPException(status_code=401, detail="Invalid tracking session")
    return session_user


def is_admin_username(username: str | None) -> bool:
    """Exact (case-insensitive) match against ADMIN_USERNAMES; no partial or domain matching."""
    return str(username or "").strip().lower() in ADMIN_USERNAMES


def admin_user_payload(session_user) -> dict:
    return {
        "username": session_user.username,
        "is_admin": is_admin_username(session_user.username),
    }


def require_tracking_user_from_request(
    authorization: str | None = None,
    tracking_token: str | None = None,
):
    """Resolve a signed-in user from either the bearer header or the dashboard cookie."""
    header = authorization
    if (not header or not header.lower().startswith("bearer ")) and tracking_token:
        header = f"Bearer {tracking_token}"
    return require_tracking_user(header)


def require_admin_user(
    authorization: str | None = None,
    tracking_token: str | None = None,
):
    """Return the signed-in admin, or raise 401 (not signed in) / 403 (signed in, not admin)."""
    session_user = require_tracking_user_from_request(authorization=authorization, tracking_token=tracking_token)
    if not is_admin_username(session_user.username):
        raise HTTPException(status_code=403, detail="Admin access required")
    return session_user


# Moved from api.py 2026-12-12 (api.py split, stage 4): the unpublished-games gate in api.py and
# the admin-only indexes in market_indexes.py both use it.
def _is_admin_request(request: Request) -> bool:
    """Whether the request carries a signed-in admin's token (header or cookie)."""
    try:
        require_admin_user(
            authorization=request.headers.get("authorization"),
            tracking_token=request.cookies.get("pm_tracking_token"),
        )
    except HTTPException:
        return False
    return True


def verify_google_identity_token(credential: str) -> dict:
    """Check a Google sign-in credential with Google's tokeninfo endpoint and return its claims.

    Raises 503 if Google sign-in isn't configured (GOOGLE_CLIENT_ID unset), 400 for a missing
    credential, 502 if Google can't be reached, and 401 if Google rejects it, it was issued for
    another client ID, or the email, subject or verified flag is missing.
    """
    if not GOOGLE_CLIENT_ID:
        raise HTTPException(status_code=503, detail="Google sign-in is not configured")
    token = str(credential or "").strip()
    if not token:
        raise HTTPException(status_code=400, detail="Missing Google credential")
    try:
        response = requests.get(
            "https://oauth2.googleapis.com/tokeninfo",
            params={"id_token": token},
            timeout=8,
        )
    except requests.RequestException as exc:
        raise HTTPException(status_code=502, detail=f"Google token verification failed: {exc}") from exc
    if response.status_code != 200:
        raise HTTPException(status_code=401, detail="Google sign-in could not be verified")
    payload = response.json()
    audience = str(payload.get("aud", "")).strip()
    email = str(payload.get("email", "")).strip().lower()
    email_verified = str(payload.get("email_verified", "")).lower() == "true"
    subject = str(payload.get("sub", "")).strip()
    if audience != GOOGLE_CLIENT_ID:
        raise HTTPException(status_code=401, detail="Google sign-in was issued for a different app")
    if not email or not email_verified or not subject:
        raise HTTPException(status_code=401, detail="Google account details were incomplete")
    return {
        "email": email,
        "sub": subject,
        "name": str(payload.get("name", "")).strip(),
        "picture": str(payload.get("picture", "")).strip(),
    }


@router.post("/tracking/session")
def tracking_session(payload: dict):
    """Retired username + PIN sign-in.

    It let anyone create an account under any unused name and had no rate limit on
    4-digit PINs; every page now uses Google sign-in. Existing sessions keep working.
    """
    raise HTTPException(
        status_code=410,
        detail="Username + PIN sign-in has been retired. Please sign in with Google.",
    )


@router.get("/tracking/auth_config")
def tracking_auth_config():
    return {
        "google_enabled": bool(GOOGLE_CLIENT_ID),
        "google_client_id": GOOGLE_CLIENT_ID,
    }


def _shared_cookie_host_ok(request: Request) -> bool:
    """The shared cookie can only be set from a host on SHARED_COOKIE_DOMAIN (browsers refuse it
    elsewhere, and a LAN address or test client shouldn't try)."""
    host = (request.headers.get("host") or "").split(":")[0].lower()
    return bool(SHARED_COOKIE_DOMAIN) and (host == SHARED_COOKIE_DOMAIN or host.endswith("." + SHARED_COOKIE_DOMAIN))


def set_shared_session_cookie(response, request: Request, token: str) -> None:
    """Set the poke6s_session cookie for every poke6s.com site, so the store sees the sign-in
    (step 9b; storefront/app/accounts.py checks it read-only). HttpOnly and Secure."""
    if _shared_cookie_host_ok(request):
        response.set_cookie(SHARED_SESSION_COOKIE, token, max_age=SHARED_COOKIE_MAX_AGE, path="/",
                            domain=SHARED_COOKIE_DOMAIN, secure=True, httponly=True, samesite="lax")


def clear_shared_session_cookie(response, request: Request) -> None:
    """Remove the shared cookie, so signing out here signs out of the store too."""
    if _shared_cookie_host_ok(request):
        response.delete_cookie(SHARED_SESSION_COOKIE, path="/", domain=SHARED_COOKIE_DOMAIN,
                               secure=True, httponly=True, samesite="lax")


@router.get("/account/store")
def account_to_store(request: Request, tracking_token: str | None = Cookie(default=None, alias="pm_tracking_token")):
    """The store's "Sign in" link lands here. Signed in on this site: set the shared cookie and go
    to the store's account page. Not signed in: the Account page first, which comes back here
    after Google sign-in (its ?return= only takes plain paths)."""
    token = (tracking_token or "").strip()
    if not token or get_session_user(token) is None:
        return RedirectResponse("/account-settings?return=/account/store", status_code=303)
    response = RedirectResponse(STORE_ACCOUNT_URL, status_code=303)
    set_shared_session_cookie(response, request, token)
    return response


@router.get("/account/sign-out")
def account_sign_out(request: Request, shared: str | None = Cookie(default=None, alias=SHARED_SESSION_COOKIE)):
    """The store's "Sign out" link: ends the session (on both sites) and goes back to the store.
    A GET on purpose (a plain link from the other site); the worst a forged link can do is sign
    someone out."""
    if shared:
        delete_session(shared)
    response = RedirectResponse(STORE_HOME_URL, status_code=303)
    clear_shared_session_cookie(response, request)
    return response


@router.post("/tracking/google_session")
def tracking_google_session(payload: dict, request: Request):
    """Sign in with Google: create the account on first use, then start a session.

    Answers like /tracking/session: {token, user: {username, is_admin}}. The account is the
    Google email; admins are recognised by is_admin_username.
    """
    identity = verify_google_identity_token(payload.get("credential", ""))
    email = identity["email"]
    existing = get_user_by_username(email)
    if existing is None:
        user_id = create_google_user(email)
        username_out = email
    else:
        user_id = int(existing["id"])
        username_out = existing["username"]
    token = create_session(user_id)
    response = JSONResponse({
        "token": token,
        "user": {
            "username": username_out,
            "is_admin": is_admin_username(username_out),
        },
    })
    # Signed in on poke6s.com too (one Poke6s account, step 9b).
    set_shared_session_cookie(response, request, token)
    return response


@router.get("/tracking/session")
def tracking_session_status(
    authorization: str | None = Header(default=None),
    tracking_token: str | None = Cookie(default=None, alias="pm_tracking_token"),
):
    session_user = require_tracking_user_from_request(authorization=authorization, tracking_token=tracking_token)
    return {"user": admin_user_payload(session_user)}


@router.delete("/tracking/session")
def tracking_session_delete(request: Request, authorization: str | None = Header(default=None),
                            shared: str | None = Cookie(default=None, alias=SHARED_SESSION_COOKIE)):
    """Sign out: end the app's session and the shared store session, and clear the shared cookie."""
    if authorization and authorization.lower().startswith("bearer "):
        token = authorization.split(" ", 1)[1].strip()
        delete_session(token)
    if shared:
        delete_session(shared)
    # Signing out here signs out of poke6s.com too.
    response = JSONResponse({"ok": True})
    clear_shared_session_cookie(response, request)
    return response


def _clean_tag_item(item) -> dict:
    """One tag from a request, checked and coerced, or a 400 saying what is wrong.

    product_id and tag are required; category_id defaults to 3 (English Pokemon) and
    sub_type_name to "" as they always have for PUT /tracking/tags. Without this, a hand-made
    request missing a field reached item["..."] in tracking_store and answered 500.
    """
    if not isinstance(item, dict):
        raise HTTPException(status_code=400, detail="each tag must be an object")
    try:
        product_id = int(item["product_id"])
    except (KeyError, TypeError, ValueError):
        raise HTTPException(status_code=400, detail="product_id must be a number") from None
    raw_category = item.get("category_id")
    try:
        category_id = 3 if raw_category is None else int(raw_category)
    except (TypeError, ValueError):
        raise HTTPException(status_code=400, detail="category_id must be a number") from None
    tag = item.get("tag")
    if not isinstance(tag, str) or not tag.strip():
        raise HTTPException(status_code=400, detail="tag must be non-empty text")
    sub_type_name = item.get("sub_type_name")
    return {
        "category_id": category_id,
        "product_id": product_id,
        "sub_type_name": "" if sub_type_name is None else str(sub_type_name),
        "tag": tag,
    }


@router.get("/tracking/tags")
def tracking_tags(authorization: str | None = Header(default=None)):
    session_user = require_tracking_user(authorization)
    return {"items": get_tags_for_user(session_user.user_id)}


@router.put("/tracking/tags")
def tracking_tags_upsert(payload: dict, authorization: str | None = Header(default=None)):
    session_user = require_tracking_user(authorization)
    fields = _clean_tag_item(payload)
    set_tag(user_id=session_user.user_id, enabled=bool(payload.get("enabled", True)), **fields)
    return {"ok": True}


@router.post("/tracking/tags/merge")
def tracking_tags_merge(payload: dict, authorization: str | None = Header(default=None)):
    session_user = require_tracking_user(authorization)
    items = payload.get("items", [])
    if not isinstance(items, list):
        raise HTTPException(status_code=400, detail="items must be a list")
    # Check every item before saving any, so a bad item in the middle doesn't leave half the
    # list merged (found 2026-12-12: a missing field answered 500).
    cleaned = []
    for index, item in enumerate(items):
        try:
            cleaned.append(_clean_tag_item(item))
        except HTTPException as error:
            raise HTTPException(status_code=400, detail=f"items[{index}]: {error.detail}") from None
    merge_tags(session_user.user_id, cleaned)
    return {"ok": True, "count": len(cleaned)}


def _normalize_tracking_view_state(payload: dict | None) -> dict:
    """Clean a saved view's state from the browser into the fields we store.

    Unknown keys are dropped, lists that aren't lists become [], and numbers and text are
    coerced, so a malformed request can't store junk that breaks the page when the view loads.
    """
    body = payload if isinstance(payload, dict) else {}
    browse_set_filters = body.get("browse_set_filters") or []
    if not isinstance(browse_set_filters, list):
        browse_set_filters = []
    good_buys_sets = body.get("good_buys_sets") or []
    if not isinstance(good_buys_sets, list):
        good_buys_sets = []

    state = {
        "category_id": int(body.get("category_id", 3) or 3),
        "tab": str(body.get("tab") or "top_movers").strip() or "top_movers",
        "segment": str(body.get("segment") or "cards").strip().lower() or "cards",
        "group_id": body.get("group_id"),
        "generation": str(body.get("generation") or "all").strip() or "all",
        "tracked_tag": str(body.get("tracked_tag") or "all").strip() or "all",
        "tracked_sort": str(body.get("tracked_sort") or "tags").strip() or "tags",
        "species_query": str(body.get("species_query") or "").strip(),
        "browse_set_filters": [str(value).strip() for value in browse_set_filters if str(value).strip()],
        "good_buys_sets": [str(value).strip() for value in good_buys_sets if str(value).strip()],
        "good_buys_set_filter_all": bool(body.get("good_buys_set_filter_all", True)),
        "good_buys_min_price": body.get("good_buys_min_price"),
        "good_buys_max_price": body.get("good_buys_max_price"),
    }
    try:
        state["group_id"] = int(state["group_id"]) if state["group_id"] is not None else None
    except (TypeError, ValueError):
        state["group_id"] = None
    try:
        state["good_buys_min_price"] = float(state["good_buys_min_price"]) if state["good_buys_min_price"] is not None else 5.0
    except (TypeError, ValueError):
        state["good_buys_min_price"] = 5.0
    try:
        state["good_buys_max_price"] = float(state["good_buys_max_price"]) if state["good_buys_max_price"] is not None else None
    except (TypeError, ValueError):
        state["good_buys_max_price"] = None
    if state["segment"] not in {"cards", "sealed"}:
        state["segment"] = "cards"
    if state["good_buys_max_price"] is not None and state["good_buys_max_price"] < state["good_buys_min_price"]:
        state["good_buys_min_price"], state["good_buys_max_price"] = state["good_buys_max_price"], state["good_buys_min_price"]
    return state


def _tracking_view_payload(row: dict) -> dict:
    state_json = row.get("state_json") or "{}"
    try:
        state = json.loads(state_json)
    except json.JSONDecodeError:
        state = {}
    return {
        "id": int(row["id"]),
        "name": str(row.get("name") or "").strip(),
        "category_id": int(row.get("category_id") or state.get("category_id") or 3),
        "ticker_enabled": bool(row.get("ticker_enabled")),
        "created_at": row.get("created_at"),
        "updated_at": row.get("updated_at"),
        "state": _normalize_tracking_view_state(state),
    }


@router.get("/tracking/views")
def tracking_saved_views(authorization: str | None = Header(default=None)):
    session_user = require_tracking_user(authorization)
    return {
        "items": [
            _tracking_view_payload(row)
            for row in list_saved_views_for_user(session_user.user_id)
        ]
    }


@router.post("/tracking/views")
def tracking_saved_views_upsert(payload: dict | None = None, authorization: str | None = Header(default=None)):
    """Save (or overwrite by name) a signed-in user's saved view. Names must be 2+ characters; the state is cleaned first."""
    session_user = require_tracking_user(authorization)
    body = payload if isinstance(payload, dict) else {}
    name = str(body.get("name") or "").strip()
    if len(name) < 2:
        raise HTTPException(status_code=400, detail="Saved view name must be at least 2 characters")
    state = _normalize_tracking_view_state(body.get("state"))
    try:
        saved_row = save_saved_view(
            session_user.user_id,
            name=name[:80],
            category_id=int(state["category_id"]),
            state_json=json.dumps(state, sort_keys=True),
            ticker_enabled=bool(body.get("ticker_enabled")),
            view_id=int(body["id"]) if body.get("id") is not None else None,
        )
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    return {"item": _tracking_view_payload(saved_row)}


@router.delete("/tracking/views/{view_id}")
def tracking_saved_views_delete(view_id: int, authorization: str | None = Header(default=None)):
    session_user = require_tracking_user(authorization)
    delete_saved_view(session_user.user_id, view_id)
    return {"ok": True}


@router.delete("/tracking/account")
def tracking_delete_account(request: Request, payload: dict | None = None, authorization: str | None = Header(default=None)):
    """Delete the signed-in account (tracking_store.delete_user) and clear the shared store sign-in."""
    session_user = require_tracking_user(authorization)
    delete_user(session_user.user_id)
    response = JSONResponse({"ok": True})
    clear_shared_session_cookie(response, request)
    return response
