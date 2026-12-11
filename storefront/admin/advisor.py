"""The Advisor page's link to the advisor bridge (deploy/advisor_bridge/README.md).

The business advisor is Claude Code with the owner's poke6s-advisor skill, running on the host as
a small service (the bridge). It reads the owner's private goals and books, which never enter this
app or its database: this module only passes questions to the bridge and answers back, and lists
the conversations the bridge keeps.

Settings (docker-compose, admin only):
    STOREFRONT_ADVISOR_URL    the bridge, default http://host.docker.internal:8012
    STOREFRONT_ADVISOR_TOKEN  the shared token (.env); unset, the page says the advisor is off
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterator
from dataclasses import dataclass

import requests
from markdown_it import MarkdownIt

# Answers often hold tables (yearly checkpoints, comparisons). Raw HTML stays escaped ("html":
# False), so an answer can't inject a script; links get target=_blank in render().
_md = MarkdownIt("commonmark", {"html": False, "linkify": False, "typographer": False}).enable("table")

CONVERSATION_ID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
MAX_QUESTION = 8000


class AdvisorError(Exception):
    """The bridge is off, unreachable or refused the call; the message is for the page."""


@dataclass
class AdvisorClient:
    url: str
    token: str
    timeout: float = 10.0

    @property
    def ready(self) -> bool:
        return bool(self.url and self.token)

    def _get(self, path: str):
        try:
            response = requests.get(self.url + path, headers=self._headers(), timeout=self.timeout)
        except requests.RequestException as exc:
            raise AdvisorError("The advisor service on the server isn't answering "
                               "(systemctl --user status poke6s-advisor-bridge).") from exc
        if response.status_code == 404:
            return None
        if response.status_code != 200:
            raise AdvisorError(f"The advisor service refused the request (HTTP {response.status_code}).")
        return response.json()

    def _headers(self) -> dict:
        return {"Authorization": f"Bearer {self.token}"}

    def conversations(self) -> list[dict]:
        return self._get("/conversations") or []

    def conversation(self, conversation_id: str) -> dict | None:
        if not CONVERSATION_ID.fullmatch(conversation_id or ""):
            return None
        return self._get(f"/conversations/{conversation_id}")

    def delete(self, conversation_id: str) -> None:
        if CONVERSATION_ID.fullmatch(conversation_id or ""):
            try:
                requests.post(f"{self.url}/conversations/{conversation_id}/delete", headers=self._headers(),
                              timeout=self.timeout)
            except requests.RequestException as exc:
                raise AdvisorError("The advisor service on the server isn't answering.") from exc

    def ask(self, message: str, conversation_id: str | None) -> Iterator[bytes]:
        """The bridge's answer as it streams: NDJSON lines (see the bridge's docstring).
        Problems come back as one {"type": "error"} line, so the page can always show them."""
        if conversation_id and not CONVERSATION_ID.fullmatch(conversation_id):
            conversation_id = None
        try:
            # No read timeout while streaming: an answer can take minutes (the bridge stops it at 10).
            response = requests.post(f"{self.url}/ask", headers=self._headers(), stream=True,
                                     json={"message": message[:MAX_QUESTION], "conversation_id": conversation_id},
                                     timeout=(self.timeout, 660))
        except requests.RequestException:
            yield error_line("The advisor service on the server isn't answering.")
            return
        with response:
            if response.status_code != 200:
                try:
                    detail = response.json().get("error", "")
                except ValueError:
                    detail = ""
                yield error_line(detail or f"The advisor service refused the question (HTTP {response.status_code}).")
                return
            try:
                for line in response.iter_lines():
                    if line:
                        yield line + b"\n"
            except requests.RequestException:
                yield error_line("The connection to the advisor dropped before the answer finished.")


def error_line(text: str) -> bytes:
    return (json.dumps({"type": "error", "text": text}) + "\n").encode()


def render(text: str) -> str:
    """An answer as HTML, with links (mostly YouTube sources) opening in a new tab."""
    return _md.render(text or "").replace("<a href=", '<a target="_blank" rel="noopener" href=')
