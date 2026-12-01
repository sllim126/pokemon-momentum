-- "Sell to Poke6s" requests (owner, 2026-12-01): the /sell-your-collection form (a description
-- and photos; the owner replies with an offer) and the /sell-your-bulk form (estimated counts per
-- rarity at the rates in data/storefront/sell_rates.json). Each request pings the private Discord
-- order channel with its number only, and shows on the admin Overview until marked answered.
-- Photos are re-encoded (no location data) and kept privately in data/storefront/sell_photos/<id>/.
-- Answered requests and their photos are deleted after a year (sell.drop_old); the privacy page
-- says so.
CREATE TABLE IF NOT EXISTS sell_requests (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    created_at TEXT NOT NULL,          -- UTC ISO-8601
    kind TEXT NOT NULL CHECK (kind IN ('collection', 'bulk')),
    name TEXT NOT NULL,
    email TEXT NOT NULL,
    details TEXT NOT NULL,             -- JSON: the form's other answers (sell.py says which)
    estimate_cents INTEGER,            -- bulk only: the counts at the rates shown on the day
    photos INTEGER NOT NULL DEFAULT 0, -- how many photos are in sell_photos/<id>/
    status TEXT NOT NULL DEFAULT 'new' CHECK (status IN ('new', 'answered')),
    answered_at TEXT
);
CREATE INDEX IF NOT EXISTS sell_requests_status ON sell_requests(status, created_at);
