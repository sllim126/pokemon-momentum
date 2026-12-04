-- Sign-up (pre-order) lists for Poke6s binders (owner, 2026-11-14; renumbered 014 on 2026-12-04). Each binder page at /binders/<slug>
-- takes an email for that design and size; when its pre-orders open the owner emails that
-- list and records it in notified_at. Code: storefront/app/binders.py and main.py. The Privacy
-- page says what is kept and why; remove an address on request with
--   DELETE FROM binder_waitlist WHERE email = '...';
-- See who is waiting for what:
--   SELECT binder, pockets, count(*) FROM binder_waitlist GROUP BY 1, 2;

CREATE TABLE binder_waitlist (
    id INTEGER PRIMARY KEY,
    email TEXT NOT NULL COLLATE NOCASE,
    binder TEXT NOT NULL,         -- the design's slug, e.g. 'fry-day'
    pockets INTEGER NOT NULL,     -- the size chosen: 4, 9, 12 ...
    created_at TEXT NOT NULL,     -- UTC ISO-8601
    notified_at TEXT,             -- set once the "pre-orders are open" email has gone out
    UNIQUE (email, binder, pockets)
);
