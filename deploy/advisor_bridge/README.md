# Advisor bridge

Connects the store admin's **Advisor** page (`http://192.168.1.240:8011/advisor`) to the owner's
business advisor: Claude Code running the `poke6s-advisor` skill on this server
(`~/.claude/skills/poke6s-advisor/`). Added 2026-12-11.

```
browser (home network) -> admin container /advisor/ask -> bridge 172.17.0.1:8012 -> claude -p (skill)
```

- **What the advisor reads** lives outside this public repo: the owner's goals and books in
  `/home/adam/poke6s-books` (private, no git) and the creators' advice in ISI-Knowledge
  (`05-Projects/Pokemon-Momentum/Channel-Advice/`). Nothing private is committed here: this folder
  is only the plumbing.
- **Conversations** are kept by the bridge in `poke6s-books/Records/advisor/chats.sqlite3`, and
  Claude's session per conversation (follow-ups use `--resume`). The store database never holds them.
- **Cost:** none beyond the owner's existing Claude subscription (Claude Code runs headless).

## Safety

The admin is LAN-only and signed in (storefront/README.md, "Admin"). Behind that:

- The bridge listens on Docker's host address `172.17.0.1:8012` only, not on the LAN.
- Every call except `/healthz` needs `STOREFRONT_ADVISOR_TOKEN`, a random token in `.env`. The
  admin container gets it; the public store and market containers don't.
- Claude runs **read-only**: Read, Grep, Glob, the skill and its search script. Editing, web
  access, subagents and every other shell command are off, and `.env`, `secrets/`, SSH keys and
  Claude's own credentials are denied even for reading. The `claude` process gets a minimal
  environment (HOME, USER, LANG, PATH), never `.env`'s secrets.
- One question at a time (a second gets "still answering"); an answer is stopped after 10 minutes.

## Run it

A systemd **user** unit (it runs as the owner, because Claude Code's sign-in is in their home folder;
lingering is on, so it starts at boot):

    ln -sf /opt/pokemon-momentum/deploy/advisor_bridge/poke6s-advisor-bridge.service ~/.config/systemd/user/
    systemctl --user daemon-reload && systemctl --user enable --now poke6s-advisor-bridge
    systemctl --user status poke6s-advisor-bridge        # logs: journalctl --user -u poke6s-advisor-bridge
    curl -s 172.17.0.1:8012/healthz                      # {"ok": true, "token_set": true}

The token: `STOREFRONT_ADVISOR_TOKEN` in `.env` (any long random string). After changing it,
restart the bridge and redeploy the admin (`deploy/update_storefront.sh`). With no token, the
Advisor page says the advisor is switched off.

## If it stops working

- "isn't answering": the bridge is down: `systemctl --user restart poke6s-advisor-bridge`.
- "stopped without an answer": Claude Code may be signed out or rate-limited. Run `claude` once
  in a terminal as the owner and check.
- Slow first search after new transcripts: the advice search rebuilds its index (about 2 minutes).
