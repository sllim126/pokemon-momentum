"""Bug reports and the owner's review notes.

Moved out of api.py unchanged on 2026-12-12 (api.py split, stage 3); api.py registers `router`.
Most bug reports arrive from Discord's #bug-reports channel (scripts/utilities/bug_reports.py);
these routes add the other ways in and the admin view, all into one queue in tracking_store.py:

- POST /bug_reports: the phone app's anonymous Feedback form. Text is trimmed and each address
  (and the whole site) is rate-limited per hour, in memory.
- POST /m-next/review-notes: the owner's Note tab (phone and desktop apps), admin only, with
  attachments stored under random names in data/review_note_attachments/.
- GET /m-next/review-attachments/<name>: downloads one attachment, admin only.
- GET /bug_reports and the /bug-reports page: the admin list of reports.

Reports may hold a visitor's name or email: never copy them into commits or docs.
"""

import json
import re
import shutil
import sys
import time
import uuid
from pathlib import Path

from fastapi import APIRouter, Cookie, Header, HTTPException, Request
from fastapi.responses import FileResponse

from scripts.dashboards.tracking_routes import require_admin_user
from scripts.dashboards.tracking_store import (
    create_bug_report,
    list_bug_reports,
)

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parent.parent

router = APIRouter()


BUG_REPORTS_HTML = SCRIPT_DIR / "bug_reports.html"


REVIEW_NOTE_ATTACHMENTS_DIR = REPO_ROOT / "data" / "review_note_attachments"


REVIEW_NOTE_PAGES = {"/m-next", "/"}  # pages with the owner's Note tab (phone app, desktop app)


# Limits for the anonymous mobile Feedback form (bug reports go to Discord): text is
# trimmed to these lengths, each address may send FEEDBACK_PER_HOUR reports an hour, and
# the whole site accepts at most FEEDBACK_SITE_PER_HOUR an hour, so the queue can't be
# flooded even with faked addresses. Counts are in memory and reset on restart.
FEEDBACK_FIELD_LIMITS = {"title": 200, "details": 5000, "expected": 2000}


FEEDBACK_OTHER_FIELD_LIMIT = 500


FEEDBACK_PER_HOUR = 5


FEEDBACK_SITE_PER_HOUR = 60


_feedback_times: dict[str, list[float]] = {}


@router.get("/bug-reports")
def bug_reports_page(authorization: str | None = Header(default=None), tracking_token: str | None = Cookie(default=None, alias="pm_tracking_token")):
    require_admin_user(authorization=authorization, tracking_token=tracking_token)
    return FileResponse(BUG_REPORTS_HTML)


def client_address(request: Request) -> str:
    """The visitor's address. The site runs behind a proxy, so use Cloudflare's header if
    present, else the last X-Forwarded-For entry (the one our proxy adds; earlier entries
    can be faked by the visitor), else the connection's address."""
    cloudflare = request.headers.get("cf-connecting-ip", "").strip()
    if cloudflare:
        return cloudflare
    forwarded = [part.strip() for part in request.headers.get("x-forwarded-for", "").split(",") if part.strip()]
    if forwarded:
        return forwarded[-1]
    return request.client.host if request.client else "unknown"


def _feedback_allowed(address: str) -> bool:
    """Per-address and site-wide hourly limits for /bug_reports."""
    now = time.monotonic()
    for key in list(_feedback_times):
        _feedback_times[key] = [t for t in _feedback_times[key] if now - t < 3600]
        if not _feedback_times[key]:
            del _feedback_times[key]
    if len(_feedback_times.get(address, [])) >= FEEDBACK_PER_HOUR:
        return False
    if sum(len(times) for times in _feedback_times.values()) >= FEEDBACK_SITE_PER_HOUR:
        return False
    _feedback_times.setdefault(address, []).append(now)
    return True


@router.post("/bug_reports")
def submit_bug_report(payload: dict, request: Request):
    """Save a mobile Feedback form submission into the bug_reports review queue."""
    if not isinstance(payload, dict):
        raise HTTPException(status_code=400, detail="Expected a JSON object")
    if not _feedback_allowed(client_address(request)):
        raise HTTPException(status_code=429, detail="Too many reports from this address; try again in an hour.")
    payload = {
        key: (str(value)[: FEEDBACK_FIELD_LIMITS.get(key, FEEDBACK_OTHER_FIELD_LIMIT)] if isinstance(value, str) else value)
        for key, value in payload.items()
    }
    title = str(payload.get("title", "")).strip()
    details = str(payload.get("details", "")).strip()
    if len(title) < 3:
        raise HTTPException(status_code=400, detail="Title must be at least 3 characters")
    if len(details) < 10:
        raise HTTPException(status_code=400, detail="Details must be at least 10 characters")

    context_payload = {
        "page_path": str(payload.get("page_path", "")).strip(),
        "page_url": str(payload.get("page_url", "")).strip(),
        "category_id": payload.get("category_id"),
        "tab": str(payload.get("tab", "")).strip(),
        "segment": str(payload.get("segment", "")).strip(),
        "chart_mode": str(payload.get("chart_mode", "")).strip(),
        "product_key": str(payload.get("product_key", "")).strip(),
        "group_id": payload.get("group_id"),
        "search_query": str(payload.get("search_query", "")).strip(),
        "reporter_username": str(payload.get("reporter_username", "")).strip(),
        "user_agent": str(payload.get("user_agent", "")).strip(),
        "expected": str(payload.get("expected", "")).strip(),
        "discord_status": "not_configured",
    }
    bug_report_id = create_bug_report(
        {
            **context_payload,
            "title": title,
            "details": details,
            "expected": context_payload["expected"],
            "context_json": json.dumps(context_payload, ensure_ascii=True),
        }
    )
    return {"ok": True, "id": bug_report_id}


@router.post("/m-next/review-notes")
async def submit_mobile_review_note(
    request: Request,
    authorization: str | None = Header(default=None),
    tracking_token: str | None = Cookie(default=None, alias="pm_tracking_token"),
):
    """Save one owner's in-place review note and any attached files.

    Used by the owner-only Note tab on the phone app (/m-next) and on the desktop app at /
    (context "page_path"), so either can be reviewed on a phone, tablet or touchscreen.
    Unknown page paths are recorded as /m-next.

    This intentionally has none of the anonymous feedback endpoint's frequency or file-type
    limits: access is restricted to the exact configured admin account. Stored filenames are
    random, and downloads are forced through an admin-only route rather than served publicly.
    """
    admin_user = require_admin_user(authorization=authorization, tracking_token=tracking_token)
    # The owner asked to avoid app-level count/type/size limits during this private review.
    # Infrastructure in front of the app may still enforce its own maximum request size.
    form = await request.form(max_files=float("inf"), max_fields=float("inf"), max_part_size=sys.maxsize)
    details = str(form.get("details") or "").strip()
    if not details:
        raise HTTPException(status_code=400, detail="Write a note before submitting.")

    try:
        context = json.loads(str(form.get("context") or "{}"))
    except json.JSONDecodeError:
        raise HTTPException(status_code=400, detail="Invalid review context.") from None
    if not isinstance(context, dict):
        raise HTTPException(status_code=400, detail="Invalid review context.")

    REVIEW_NOTE_ATTACHMENTS_DIR.mkdir(parents=True, exist_ok=True)
    attachments = []
    stored_paths = []
    try:
        for upload in form.getlist("files"):
            # request.form() returns Starlette's UploadFile base class rather than always
            # preserving FastAPI's subclass, so use the small file/filename protocol here.
            if not hasattr(upload, "file") or not getattr(upload, "filename", ""):
                continue
            stored_name = uuid.uuid4().hex
            target = REVIEW_NOTE_ATTACHMENTS_DIR / stored_name
            with target.open("wb") as output:
                shutil.copyfileobj(upload.file, output)
            stored_paths.append(target)
            attachments.append({
                "filename": Path(upload.filename).name,
                "content_type": upload.content_type or "application/octet-stream",
                "url": f"/m-next/review-attachments/{stored_name}",
            })

        page_path = context.get("page_path") if context.get("page_path") in REVIEW_NOTE_PAGES else "/m-next"
        page_url = str(context.get("page_url") or page_path)
        context.update({
            "review_note": True,
            "attachments": attachments,
        })
        report_id = create_bug_report({
            "reporter_username": admin_user.username,
            "page_path": page_path,
            "page_url": page_url,
            "category_id": context.get("category_id"),
            "tab": context.get("list") or "check",
            "segment": context.get("kind"),
            "product_key": context.get("product_key"),
            "search_query": context.get("search_query"),
            "title": str(form.get("title") or "").strip() or "Review note",
            "details": details,
            "context_json": json.dumps(context, ensure_ascii=True),
        })
    except Exception:
        for path in stored_paths:
            path.unlink(missing_ok=True)
        raise
    return {"ok": True, "id": report_id, "attachments": len(attachments)}


@router.get("/m-next/review-attachments/{stored_name}")
def mobile_review_attachment(
    stored_name: str,
    authorization: str | None = Header(default=None),
    tracking_token: str | None = Cookie(default=None, alias="pm_tracking_token"),
):
    """Download a review attachment after re-checking owner access."""
    require_admin_user(authorization=authorization, tracking_token=tracking_token)
    if not re.fullmatch(r"[0-9a-f]{32}", stored_name):
        raise HTTPException(status_code=404, detail="Attachment not found")
    path = REVIEW_NOTE_ATTACHMENTS_DIR / stored_name
    if not path.is_file():
        raise HTTPException(status_code=404, detail="Attachment not found")
    response = FileResponse(path, media_type="application/octet-stream")
    response.headers["Content-Disposition"] = "attachment"
    response.headers["X-Content-Type-Options"] = "nosniff"
    return response


@router.get("/bug_reports")
def bug_reports(
    limit: int = 200,
    authorization: str | None = Header(default=None),
    tracking_token: str | None = Cookie(default=None, alias="pm_tracking_token"),
):
    require_admin_user(authorization=authorization, tracking_token=tracking_token)
    return {"items": list_bug_reports(limit=limit)}
