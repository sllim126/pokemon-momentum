"""The admin's Blog drafts page: drafts and scheduled posts, soonest first, linking to the
public pages, plus the last few published. Uses the synthetic store from conftest.py."""

from __future__ import annotations

from dataclasses import replace

from fastapi.testclient import TestClient

from storefront.admin.main import create_admin_app
from storefront.tests.test_admin import HOME, config, password_hash, sign_in  # noqa: F401


def write(folder, slug: str, date: str, draft: bool, title: str) -> None:
    (folder / f"{slug}.md").write_text(
        f"---\ntitle: {title}\ndate: {date}\ndescription: About {title}.\ndraft: {'true' if draft else 'false'}\n---\nSome words.\n",
        encoding="utf-8")


def test_blog_drafts_lists_waiting_and_recent_posts(imported, config, tmp_path):
    folder = tmp_path / "articles"
    folder.mkdir()
    write(folder, "old-post", "2020-01-02", False, "An Old Post")
    write(folder, "later-draft", "2099-03-01", True, "A Later Draft")
    write(folder, "soon-scheduled", "2099-01-05", False, "Scheduled Soon")
    plan = tmp_path / "plan.txt"
    plan.write_text("# a comment\n2099-01-05 | Already Written\n2099-02-01 | Planned Middle\n"
                    "2020-05-05 | Long Past\nnot a line\n", encoding="utf-8")
    app = create_admin_app(imported, replace(config, articles_dir=folder, articles_plan_file=plan))
    with TestClient(app, client=HOME, follow_redirects=False) as client:
        assert client.get("/blog-drafts").status_code == 303          # signed out: to the login page
        page = sign_in(client).get("/blog-drafts").text
    assert "Blog drafts</a>" in page and 'class="nav-sep"' in page
    up_next, recent = page.split("Recently published")
    # Soonest first, each linked to the public page, with its status.
    assert up_next.index("Scheduled Soon") < up_next.index("A Later Draft")
    assert "/articles/soon-scheduled" in up_next and "/articles/later-draft" in up_next
    assert ">Draft<" in up_next and ">Scheduled<" in up_next and "About A Later Draft." in up_next
    assert "Mon Jan 5" in up_next
    assert "An Old Post" in recent and "An Old Post" not in up_next
    # Planned titles sit in date order with their tag; one whose date has a post, or that's past, is dropped.
    assert up_next.index("Scheduled Soon") < up_next.index("Planned Middle") < up_next.index("A Later Draft")
    assert "Not written yet" in up_next
    assert "Already Written" not in page and "Long Past" not in page and "a comment" not in page


def test_blog_drafts_with_nothing_waiting(imported, config, tmp_path):
    app = create_admin_app(imported, replace(config, articles_dir=tmp_path / "missing",
                                             articles_plan_file=tmp_path / "no-plan.txt"))
    with TestClient(app, client=HOME, follow_redirects=False) as client:
        page = sign_in(client).get("/blog-drafts").text
    assert "Nothing waiting" in page
