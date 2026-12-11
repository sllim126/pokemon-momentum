// The Advisor page (templates/advisor.html): send the question, stream the answer in.
// /advisor/ask answers with NDJSON lines from the advisor bridge: start, status, text, then
// done or error (deploy/advisor_bridge/advisor_bridge.py). While it streams, the answer is shown
// as plain text; on "done" the page reloads the conversation, which shows it formatted.
(function () {
  "use strict";
  var form = document.getElementById("advisor-ask");
  if (!form) return;
  var box = document.getElementById("advisor-messages");
  var input = document.getElementById("advisor-message");
  var status = document.getElementById("advisor-status");
  var button = form.querySelector("button[type=submit]");
  var idleStatus = status.textContent;

  function bottom() { box.scrollTop = box.scrollHeight; }
  function bubble(kind, text) {
    var div = document.createElement("div");
    div.className = "msg " + kind;
    div.textContent = text || "";
    box.appendChild(div);
    bottom();
    return div;
  }
  function finish(message) {
    button.disabled = false;
    input.disabled = false;
    status.textContent = message || idleStatus;
  }
  bottom();

  input.addEventListener("keydown", function (e) {
    if (e.key === "Enter" && !e.shiftKey && !e.isComposing) {
      e.preventDefault();
      form.requestSubmit();
    }
  });

  form.addEventListener("submit", function (e) {
    e.preventDefault();
    var question = input.value.trim();
    if (!question || button.disabled) return;
    var data = new FormData(form);
    var intro = box.querySelector(".advisor-intro");
    if (intro) intro.remove();
    bubble("user", question);
    var answer = bubble("assistant streaming", "");
    input.value = "";
    button.disabled = true;
    input.disabled = true;
    status.textContent = "Thinking…";
    var conversation = data.get("conversation_id");
    var text = "";

    function handle(ev) {
      if (ev.type === "start" && ev.conversation_id) {
        conversation = ev.conversation_id;
      } else if (ev.type === "status") {
        status.textContent = ev.text + "…";
      } else if (ev.type === "text") {
        text += ev.text;
        answer.textContent = text.replace(/^\s+/, "");
        status.textContent = "Writing…";
        bottom();
      } else if (ev.type === "done") {
        window.location.href = "/advisor?c=" + encodeURIComponent(ev.conversation_id || conversation);
      } else if (ev.type === "error") {
        answer.remove();
        bubble("error", ev.text);
        if (ev.conversation_id) conversation = ev.conversation_id;
        form.elements.conversation_id.value = conversation || "";
        finish();
      }
    }

    fetch(form.action, { method: "POST", body: data, credentials: "same-origin" }).then(function (response) {
      if (!response.ok || !response.body) {
        return response.text().then(function (body) { throw new Error(body || ("HTTP " + response.status)); });
      }
      var reader = response.body.getReader();
      var decoder = new TextDecoder();
      var buffer = "";
      function pump() {
        return reader.read().then(function (chunk) {
          if (chunk.done) {
            if (buffer.trim()) handle(JSON.parse(buffer));
            if (button.disabled) finish("The answer stopped early. Reload to see what was saved.");
            return;
          }
          buffer += decoder.decode(chunk.value, { stream: true });
          var lines = buffer.split("\n");
          buffer = lines.pop();
          lines.forEach(function (line) {
            if (line.trim()) { try { handle(JSON.parse(line)); } catch (err) { /* skip a bad line */ } }
          });
          return pump();
        });
      }
      return pump();
    }).catch(function (err) {
      answer.remove();
      bubble("error", String(err.message || err));
      finish();
    });
  });
})();
