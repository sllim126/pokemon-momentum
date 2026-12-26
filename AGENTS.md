# Working on Pokemon Momentum

Instructions for anyone changing this repository: people, Claude Code, Codex or any other
coding agent. Read this first, then `docs/todo.txt`.

## Where the work is tracked

- **`docs/todo.txt` is the work list.** Start there to find what to do next, and keep it
  current while you work. Don't rely on chat history, agent memory or a tool's own task
  list: the next agent won't see them.
- When you start an item, mark it `[in progress]` and note where you are if you stop
  partway. When you finish, move it to "Recently Completed" with the date. When you spot
  new work, add it under the right section with a status tag (the tags are explained at
  the top of the file).
- Finished items move to `docs/todo_archive.txt` at the next milestone (see below).
- Project map: `docs/project_status.md`. Every server route: `docs/api_routes.md`. Desktop
  app guide: `docs/desktop_app.md`. New mobile app: `docs/mobile_app_plan.md`. New storefront
  (replacing Squarespace on poke6s.com): `docs/storefront_plan.md`. Blog posts: `docs/blog_guide.md`. Lorcana research site
  (planned): `docs/lorcana_market_plan.md`. What the market site holds and where each part
  could go: `docs/market_inventory.md`. Operating
  steps and the job schedule: `docs/operator_runbook.txt`. Data flow: `docs/data_flow.txt`.
- **Handing over between agents.** The owner switches between Claude Code, Codex and others.
  A tool's own memory, skills or chat history are invisible to the next one, so anything
  worth knowing goes in this file, the docs or `docs/todo.txt`. Commit work at the end of a
  session, even partway (on a branch, with the todo item saying where it stopped), so the
  next agent doesn't find unexplained uncommitted changes.

## Ground rules

- **The GitHub repository is public.** Never commit secrets or the owner's personal,
  business or financial plans. Identifiers already in the code, such as the default admin
  sign-in address and the #bug-reports channel ID, are fine: they don't grant access.
- **Secrets** live in `.env` (Squarespace, Discord webhook and bot token, PriceCharting, Google, PSA).
  Never print, paste, log or commit them. When you need to show `.env`, list names only.
  Never log the PriceCharting download URL; it contains the token.
- **Data files are not commits.** Don't commit changes under `data/` or exported CSVs
  (`data/market_prices_latest.csv`, `products_*.csv`,
  `data/archive/squarespace_exports/*`) unless the owner asks.
- **The live store.** Ask before any change that reaches the live Squarespace store.
- **Outside data sources:**
  - TCGCSV: one fetch per file per day, at least 100 ms between requests (the code uses
    150 ms), and stop on HTTP 403 or 429.
  - PriceCharting: one CSV download per game a day (Pokemon, and Lorcana since 2026-12-26), and
    every price shown links back to PriceCharting. Display is allowed by written permission
    (2026-10-09) on that condition. Keep their data deletable in one step (`data/pricecharting/`
    and the `pricecharting_prices`, `pricecharting_chinese_prices` and
    `pricecharting_lorcana_prices` tables), in case the plan is cancelled.
- **No new costs.** Don't add paid services, APIs or subscriptions without the owner's OK;
  the budget is tight and time is the main investment.
- **Graded prices don't rise steadily with grade.** PSA 1s often sell above mid grades
  because some collectors collect only 1s. Never treat that as an outlier or build checks
  that assume higher grade means higher price.
- **The phone site is the mobile app** (`scripts/dashboards/mobile_app.html`, plan
  `docs/mobile_app_plan.md`). The owner switched it on early, 2026-10-31: phones get it at `/`,
  `/mobile` and `/m-next`. The old phone page (`mobile_dashboard.html`) and the old research
  dashboard (`dashboard.html`) were deleted on 2026-10-31; git tag
  `backup/before-mobile-cleanup-2026-10-31` holds the last copy.
- **Bug reports go to Discord** (`#bug-reports`). Don't add on-site bug forms to new pages.
  Discord messages (every 15 minutes) and the phone app's feedback form land in one queue; the
  store admin's Overview lists the open ones. When the owner says "look at bug report #N", read
  it with `docker-compose exec -T pokemon-momentum python scripts/utilities/bug_reports.py show N`,
  fix it, then `... bug_reports.py resolve N`. Reports may hold a visitor's name or email: never
  copy those into commits or docs.
- **Private folders, never committed:** `docs/chat_history/` (past Codex and ChatGPT chats, for
  background; older decisions there may have been reversed since, and the docs win) and
  `docs/private/` (the owner's store rules and business ideas). Both are git-ignored. Read them
  when useful, but never copy their business details into committed files.
- **Reviewing past chats.** Grafana's home page lists Claude Code and Codex chats nobody has
  reviewed yet. When the owner asks for a review: list them with
  `python3 /home/adam/Downloads/ISI-Knowledge/scripts/monitoring/today/today_feed.py chats --domain pokemon`
  (each line gives the chat's file), read each one, and put its decisions and open items where they
  belong: website work in `docs/todo.txt`, Poke6s business in `/home/adam/poke6s-books/Records/TODO.md`.
  Then mark it: `... today_feed.py mark <id> reviewed --by <your tool> --note "what moved where"`
  (or `skipped` when there was nothing to keep). The marks go in
  `docs/chat_history/review_ledger.tsv` (git-ignored). Details: that script's folder, `README.md`.
- **Documentation is part of the job.** A human must be able to review the code: comment
  the non-obvious parts and update the docs a change affects, in the same commit.

## Running things

- **The live market site runs from its own clone**, `~/poke6s-market`, which holds `main` only
  (container `pokemon-momentum`, port 8001). This folder is where work happens; switching
  branches here no longer changes the live site. Data, logs and `.env` stay in this folder.
- **Going live:** after merging to `main`, run `deploy/update_market.sh`. That is the only way
  code (Python, HTML, CSS or JavaScript) reaches the live site; it logs every deploy in
  `logs/market_deploys.log`, and `deploy/update_market.sh <commit>` rolls back. Never
  `docker-compose up` the market site from this folder. `docker-compose restart
  pokemon-momentum` is still fine (it keeps the clone). Details: `docs/operator_runbook.txt`,
  "Deploying the market site".
- **Seeing a branch before it goes live:** `deploy/preview_branch.sh <branch>` runs it at
  `http://<server>:8095/` on the LAN with the live data read-only; `--stop` ends it.
- The storefront (port 8010) works the same way from `~/poke6s-store`: after merging storefront
  work to `main`, update it with `deploy/update_storefront.sh`.
- Tests: `make test-all`. It runs this folder's code (your branch or worktree) in a throwaway
  container, not in the live one, which runs `main`.
- Desktop pages: check at 1920×1080 and 1366×768 with no page scroll and no console errors
  (see `docs/desktop_app.md`).

## Git

- Work on a branch, not on `main`.
- Commit messages: a short imperative summary line, then a body explaining why if needed.
  End with the co-author line your tool uses (Claude uses
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`).
- Merge to `main` and push only when the owner asks, or when they say the codeword below.
  Never force-push `main`.

## The codeword: "milestone"

When the owner says **milestone** (or "milestone: <name>"), finish and file the work
without asking further questions. Saying the word is permission to commit, merge to
`main` and push. It is not permission for anything else, such as live store changes or
committing data files.

1. **Settle in-progress work.** Finish what's small enough to finish. For anything left
   partway, make sure it works or is switched off, and record in `docs/todo.txt` exactly
   where it stopped.
2. **Run the tests** (`make test-all`). If they fail, stop here and report the failures; do
   not merge or push a failing build.
3. **Comments.** Check that the code changed since the last milestone has clear comments
   and docstrings, and that none of them are now wrong.
4. **Docs.** Update every doc the changes affect: usually `docs/project_status.md`, and
   `docs/desktop_app.md`, `docs/operator_runbook.txt`, `docs/data_flow.txt` or `README.md`
   when behavior, routes, settings or steps changed. Update their "Last reviewed" dates.
5. **Todo list.**
   - Done items go to "Recently Completed" with the date.
   - Items finished before the previous milestone move to `docs/todo_archive.txt`, newest
     month first.
   - Add the next steps you discovered, with status tags.
   - Update the "Last updated" line with today's date and the milestone name.
6. **Commit.** Run `git status`. Stage only project files, never `.env` or the data files
   listed above. If you're on `main`, first create a branch named
   `milestone/<date>-<short-name>`.
7. **Merge and push.** Merge the branch into `main` with `--no-ff`, push `main` to
   `origin`, and return to `main`. Then put it live: `deploy/update_market.sh` (and
   `deploy/update_storefront.sh` if storefront code changed). It must report "Pages answer".
8. **Report back** briefly: what was committed (hashes), the test result, anything skipped
   and why, and the top `[next]` items in `docs/todo.txt`.
