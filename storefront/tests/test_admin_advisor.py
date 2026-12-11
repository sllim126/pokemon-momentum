"""The admin's Advisor page (admin/advisor.py): conversations from the bridge, a streamed answer,
deleting, and what the page says when the advisor is off. The bridge is faked."""

from __future__ import annotations

import json
import re

from fastapi.testclient import TestClient

from storefront.admin import advisor
from storefront.admin.main import create_admin_app
from storefront.tests.test_admin import HOME, config, password_hash, sign_in  # noqa: F401

CONV = "5a713ada-4707-47cf-b95b-310e3c40b0a4"


class FakeAdvisor:
    ready = True

    def __init__(self):
        self.asked, self.deleted = [], []

    def conversations(self):
        return [{"id": CONV, "title": "Refunds question", "updated": "2026-12-11T10:00:00Z", "messages": 2}]

    def conversation(self, conversation_id):
        if conversation_id != CONV:
            return None
        return {"id": CONV, "title": "Refunds question", "messages": [
            {"role": "user", "text": "How do I cut <b>refunds</b>?", "created": ""},
            {"role": "assistant", "text": "Ship with **tracking** ([PokePastor](https://youtu.be/x7Cr3EI3Fvw)).\n\n"
                                          "<script>alert(1)</script>\n\n| Year | Profit |\n|---|---|\n| 2027 | $400 |",
             "created": ""}]}

    def delete(self, conversation_id):
        self.deleted.append(conversation_id)

    def ask(self, message, conversation_id):
        self.asked.append((message, conversation_id))
        yield b'{"type": "start", "conversation_id": "%s"}\n' % CONV.encode()
        yield b'{"type": "text", "text": "Hello"}\n'
        yield b'{"type": "done", "conversation_id": "%s"}\n' % CONV.encode()


def token(page: str) -> str:
    return re.search(r'name="form_token" value="([^"]+)"', page).group(1)


def test_advisor_page_lists_and_renders_safely(imported, config):
    fake = FakeAdvisor()
    with TestClient(create_admin_app(imported, config, advisor_client=fake), client=HOME,
                    follow_redirects=False) as client:
        assert client.get("/advisor").status_code == 303                    # signed out: to the login page
        page = sign_in(client).get(f"/advisor?c={CONV}").text
    assert "Advisor</a>" in page and "Refunds question" in page
    assert "&lt;b&gt;refunds&lt;/b&gt;" in page                          # the question is escaped
    assert "<strong>tracking</strong>" in page and "<table>" in page      # the answer is formatted
    assert "<script>alert" not in page                                    # raw HTML in an answer is escaped
    assert 'target="_blank" rel="noopener" href="https://youtu.be/x7Cr3EI3Fvw"' in page
    assert f'name="conversation_id" value="{CONV}"' in page


def test_advisor_ask_streams_and_needs_the_form_token(imported, config):
    fake = FakeAdvisor()
    with TestClient(create_admin_app(imported, config, advisor_client=fake), client=HOME,
                    follow_redirects=False) as client:
        page = sign_in(client).get("/advisor").text
        assert client.post("/advisor/ask", data={"form_token": "wrong", "message": "hi"}).status_code == 403
        response = client.post("/advisor/ask", data={"form_token": token(page), "message": "  Should I buy?  ",
                                                     "conversation_id": ""})
    assert response.status_code == 200 and response.headers["content-type"].startswith("application/x-ndjson")
    events = [json.loads(line) for line in response.text.splitlines()]
    assert [e["type"] for e in events] == ["start", "text", "done"]
    assert fake.asked == [("Should I buy?", None)]


def test_advisor_delete(imported, config):
    fake = FakeAdvisor()
    with TestClient(create_admin_app(imported, config, advisor_client=fake), client=HOME,
                    follow_redirects=False) as client:
        page = sign_in(client).get(f"/advisor?c={CONV}").text
        response = client.post(f"/advisor/{CONV}/delete", data={"form_token": token(page)})
    assert response.status_code == 303 and fake.deleted == [CONV]


def test_advisor_off_without_a_token(imported, config):
    # The default config has no advisor token: the page says it's off and offers no question box.
    with TestClient(create_admin_app(imported, config), client=HOME, follow_redirects=False) as client:
        page = sign_in(client).get("/advisor").text
    assert "switched off" in page and "advisor-ask" not in page


def test_client_reports_a_down_bridge_as_an_error_line():
    client = advisor.AdvisorClient("http://127.0.0.1:9", "token", timeout=0.5)
    lines = list(client.ask("hi", "not-an-id"))
    assert json.loads(lines[0])["type"] == "error"
