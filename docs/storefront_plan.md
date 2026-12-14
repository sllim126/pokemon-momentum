# New storefront for poke6s.com: plan

Last reviewed: 2026-12-04
**Status: live on https://poke6s.com/ since 2026-11-11**, self-hosted on the owner's server
through a Cloudflare Tunnel (runbook "poke6s.com hosting"); Stripe Checkout has been live since
2026-11-13. Phases 1 to 4 are complete: the LAN-only admin covers orders, shipping, products,
pricing, refunds, reports and supplier tools; articles, social cards, the Merchant Center feed
(set up 2026-11-30) and the market buy button are live. Phase 5 (binders) is in progress:
the owner's decisions were made 2026-12-04, and the build is next. Phase 6 (video and voice) is planned; its voice-over tool is built. Routine work with
no end date (blog posts, listings, monthly reports) is under "Ongoing", after the phases. Google Search Console is set up, and its
numbers are on Grafana's Store dashboard.
Developer guide for the code: `storefront/README.md`. See "Progress log" at the end.

The owner decided on 2026-10-31 to replace the Squarespace store with our own storefront on
`poke6s.com`, hosted on the owner's servers. This file is the whole plan:
- what to build, and how it fits together,
- what it costs,
- the order of work,
- the decisions still open.

It's written so Codex can start the build, and so Claude (or anyone) can pick it up wherever
the last agent stopped. Work items are in `docs/todo.txt` under "Own storefront on poke6s.com".
What the current Squarespace site has and does: `docs/storefront_current_site.md`.

## Goals

- **Lean, but not invisible.** No monthly platform fee. Fixed costs are the domain and nothing
  else, but the store must be easy to find: search engines, Google's free product listings,
  social sharing cards, and links from market.poke6s.com.
- **Full ownership.** Products, prices, photos, articles, page text, customer list and order
  history all live in files and a database we control. No piece should be hard to move to
  another host. The site is plain server-rendered HTML that any Linux machine can run.
- **What other card shops online offer:** browse and search, clear product pages with photos
  and condition, a cart, a familiar card checkout (Apple Pay and Google Pay included), order
  emails, shipping and returns policies, and articles.
- **Fits the existing tools.** Reuse this repo's intake, pricing and market data. Show our
  market price next to our price; that's something Squarespace and TCGplayer can't do.
- **Simple to run.** One person runs the business part-time. Orders, shipping, sales tax
  reports and bookkeeping exports must take minutes, not evenings.

## Decided (owner, 2026-10-31)

- **No Squarespace renewal.** The website plan ended 2026-11-14; the domain stays registered.
- **Our own storefront on poke6s.com**, hosted on the owner's server. market.poke6s.com stays
  the research site.
- **Stripe for payments.** Approved, no monthly fee. We use Stripe's hosted Checkout page, so
  card details never reach our server.
- **TCGplayer stays** for its buyer traffic (marketplace and the Pro site
  `poke6s.tcgplayerpro.com`). The Pro site can't use our domain or be embedded, which is part
  of why we're building our own.
- **Custom themed binders and accessories** will be sold on our own site, since TCGplayer can't
  list custom products.

## How it fits together

```
                        Internet
                           |
                 Cloudflare (free plan)
        DNS · Tunnel · page cache · Web Analytics
              |                         |
        poke6s.com                market.poke6s.com
              |                         |
  ┌─ owner's server, Docker ───────────────────────────────────┐
  │  storefront container           pokemon-momentum container   │
  │  (FastAPI + Jinja2, SQLite)     (existing market site)       │
  │        |   reads market prices from data/storefront/         │
  │        |   market_reference.json (written by the market      │
  │        |   app's jobs)                                       │
  │  store admin (own app and port, LAN only, no tunnel route)   │
  └──────────────────────────────────────────────────────────────┘
              |  Checkout Session          ^ webhooks / polling
              v                            |
          Stripe hosted Checkout ──────────┘
```

- **A separate `storefront` service in this repo's `docker-compose.yml`**, with code under
  `storefront/`. Keeping it out of the market app means a crash or a heavy job there can't take
  the shop down, and the shop can later move to another machine on its own.
- **Server-rendered pages** (FastAPI + Jinja2 templates; small vanilla JavaScript for the cart).
  That keeps it fast, readable by search engines, and free of a build toolchain.
- **SQLite** (WAL mode) for products, stock and orders, at `data/storefront/store.db`. It's one
  file that's easy to back up and handles transactions properly. The market site's DuckDB stays
  separate.
- **Market prices** come from a small JSON file the market app writes after its daily update
  (`data/storefront/market_reference.json`: product ID → market price, 30-day trend, page link).
  The store never queries the market database directly.
- **Cloudflare Tunnel** publishes the site without opening ports and keeps working when the home
  IP changes. Cloudflare caching keeps product pages loading during short server outages. This
  needs the domain's DNS moved to Cloudflare (free; the domain can stay registered at
  Squarespace). The Microsoft 365 mail records must be copied exactly. See Phase 0.
- **The admin pages run on a separate port, reachable only on the home network.** They're never
  published through the tunnel. Remote access later would go through Cloudflare Access, which is
  free for small teams. Concretely (security review 2026-11-11, item 15), because everything on
  port 8010 is public:
  - the admin is **its own app** (its own FastAPI app and uvicorn process, e.g. a
    `storefront-admin` service on port 8011), never routes added to the public app.
    `storefront/tests/test_public_surface.py` fails if the public app gains `/admin` pages or
    any new write route;
  - its port is published to the LAN address only (e.g. `192.168.1.240:8011:8011`), and the
    tunnel never gets a route to it;
  - it refuses any request that came through Cloudflare (a `CF-Connecting-IP` or `CF-Ray`
    header), so a mistaken tunnel route still can't expose it;
  - it still requires a sign-in and CSRF tokens on forms, even on the home network.
- **Later option, if home uptime becomes a problem:** publish the catalog as static files to
  Cloudflare Pages (free) and run the checkout step as a Cloudflare Function. Orders then wait at
  Stripe until the server comes back. Not part of the first build; the design shouldn't rule it
  out.

## Services and costs

Prices as published on 2026-10-31; check current pricing before relying on them.

| Service | Used for | Cost |
|---|---|---|
| Owner's server, Docker | Hosting the store, admin and jobs | $0 extra (already running) |
| Domain `poke6s.com` (Squarespace Domains) | The address | about $20/yr + tax. Optional later: transfer to Cloudflare Registrar at cost (about $10/yr) |
| Cloudflare free plan | DNS, Tunnel, caching, Web Analytics, Access | $0 |
| Stripe | Card, Apple Pay and Google Pay checkout; receipts; refunds | 2.9% + 30¢ per US card payment; +1.5% international cards; +1% currency conversion; $15 per dispute. No monthly fee |
| Stripe Tax (optional, see "Sales tax") | Working out sales tax from the address | 0.5% per transaction where it calculates tax |
| Microsoft 365 (existing) | Order and shipping emails from admin@poke6s.com | $0 extra |
| Google Search Console, Merchant Center | Search indexing; free product listings in Google Shopping | $0 |
| Pirate Ship (existing) | Shipping labels | $0 (postage only) |
| Discord webhook (existing) | New-order and dispute alerts | $0 |
| Later, optional: small rented server (Hetzner about $5/mo) | If home hosting proves unreliable | Only if needed |

**No other paid services** without the owner's OK (`AGENTS.md`).

## What the store does

### First release (Phases 1–3)

**For shoppers**
- Home page: featured products, new arrivals, links into categories, short About blurb.
- Catalog: browse by category (sealed, singles, accessories), language (English / Japanese),
  set, and type (booster box, bundle, pack, ETB, tin, collection box, single). Sort by newest
  and by price. Keyword search over title, set, card number and Pokémon name.
- Product page:
  - photos (zoom on click), title, set and number, language, condition (singles),
    price, stock ("Only 2 left"), shipping class;
  - **our market price and 30-day trend** with a link to the market.poke6s.com page, and
    the PriceCharting link-back where its data is shown (`AGENTS.md`);
  - "Also on TCGplayer" link (optional, per product).
- Cart kept in the browser (localStorage). Quantity limits per product, matching stock.
- **Checkout on Stripe's hosted page:**
  - cards, Apple Pay, Google Pay and Link;
  - shipping address collection (US only at launch);
  - shipping options;
  - promotion codes;
  - Stripe's emailed receipt.
- Order confirmation page, and an **order status page** (order number + email) showing
  paid / shipped / tracking.
- Pages:
  - About, FAQ, Shipping, Returns & cancellations, Terms, Privacy;
  - Contact: email link to admin@poke6s.com, no form (spam, and the project's no-form
    rule for bugs).
- Mobile-first layout that works from phones to wide desktop screens.

**For the owner (admin, local network only)**
- **Products:**
  - add and edit products, upload photos, set price, stock and visibility;
  - bulk import from CSV, reusing the existing intake scripts for singles (SKU = TCGplayer
    product ID) and sealed (mapping in `data/squarespace_tcgplayer_mapping.csv`, to be
    renamed);
  - suggested prices from the existing store price rules
    (`scripts/build_store_price_targets.py`, `data/store_price_rules.csv`,
    `scripts/common/selling_costs.py`).
- **Orders:** list and detail; mark shipped with carrier and tracking (sends the shipping email);
  partial or full refund (through Stripe); notes.
- **Shipping:** a **Pirate Ship CSV export** of unshipped orders, and packing slips (printable
  HTML).
- **Stock:**
  - every change is logged with a reason (sale, restock, adjustment, sold on TCGplayer);
  - a **TCGplayer reconciliation CSV**: what sold here since the last export, so TCGplayer
    quantities can be lowered (TCGplayer gives no API access to new developers).
- **Sales tax report:** Utah taxable sales and tax collected, by period and by rate area, ready
  for the TAP return.
- **Bookkeeping export:** monthly CSV of orders, refunds, Stripe fees and payouts in the column
  layout the owner's private ledger uses (agree the columns with the owner before building).
- **Alerts:** a Discord message for each new order, dispute or failed payment webhook.

**Behind the scenes**
- SEO:
  - server-rendered HTML, clean addresses, `sitemap.xml`, `robots.txt`, canonical tags;
  - JSON-LD structured data (Product with Offer price and availability, BreadcrumbList,
    Organization);
  - Open Graph and Twitter card tags, so links shared on social media show the photo, title
    and price.
- **301 redirects** from every old Squarespace address (`/shop/p/<slug>`, category pages,
  `/faq-1`, `/new-page`, …) to the new ones. Page and category addresses are in a committed
  `storefront/redirects.csv`; product addresses are recorded by the importer in the
  `product_redirects` table, so they follow a product's current slug.
- **Google Merchant Center feed** (`/feeds/google.xml`) for free Shopping listings. **Built
  2026-11-26**; the owner connects it in Merchant Center (todo "Merchant Center").
- **Images:** originals kept, plus resized WebP versions for lists and pages. Served with long
  cache headers.
- **Cloudflare Web Analytics** (no cookies, so no cookie banner needed).
- **Accessibility:** proper labels, keyboard use, colour contrast, alt text on photos.

### Later (Phases 4–5)

- **Articles / blog:** Markdown files with front matter under `storefront/content/articles/`,
  rendered to pages with their own social cards. Version history comes from git, so the
  owner fully owns the writing.
- **Newsletter:** sign-up with a confirmation email, stored in our database, with unsubscribe
  links. Sending starts as collect-only; choose a sending method when the list is big enough
  (Microsoft 365 for a small list, or a free tier elsewhere with the owner's OK).
- **Custom binders and accessories:** products with variants (design, size), made-to-order or
  pre-order flags, longer shipping times shown on the page.
- **"Buy from Poke6s" on market.poke6s.com** switched from the Squarespace export to the new
  store's stock. Then retire the Squarespace scripts.
- **Nice to have:** back-in-stock email alerts, wishlists (browser-stored), bundles,
  local-pickup option (needs a sales-tax answer), customer reviews.

### Not planned

- Passwords. (Customer accounts were "not planned" until the owner chose one Poke6s account,
  2026-11-23: Google sign-in shared with the market site, step 9b. Guest checkout stays.)
- Storing card details. Stripe holds all payment data; our server sees only order totals and
  the shipping address.
- An on-site bug form (bugs go to Discord `#bug-reports`). A support message box was added to
  /contact at the owner's request (2026-11-23, step 9b stage 3), beside email and Discord.

## Addresses (URL scheme)

| Address | Page |
|---|---|
| `/` | Home |
| `/shop` | All products (filters as query parameters: `?lang=ja&type=booster-box&set=sv11`) |
| `/c/<category>` | Category, e.g. `/c/booster-boxes`, `/c/singles`, `/c/accessories` |
| `/sets/<set-slug>` | Everything we stock from one set |
| `/p/<slug>` | Product page |
| `/cart`, `/checkout` (POST), `/order/thanks`, `/order/status` | Buying |
| `/articles`, `/articles/<slug>` | Articles (built 2026-10-31; old `/resources/...` addresses redirect here) |
| `/collector-hub` | Collector Hub: checklists and placeholder print pages explained (moved from the market 2026-11-20) |
| `/placeholders`, `/placeholders/files/<bucket>/<path>`, `/placeholders/download/<id>` | Placeholder Library and the generated print pages, checklists and CSVs it serves (moved from the market 2026-11-20; files read from the nightly-rebuilt "TCG Placeholders" folder) |
| `/binder-art` | Binder Art Maker, free tool (moved from market.poke6s.com 2026-11-20); `/binder-art/logos.json` and `/binder-art/logos/<groupId>.png` for its set-logo list |
| `/about`, `/faq`, `/shipping`, `/returns`, `/terms`, `/privacy`, `/contact`, `/market-terms` (the market site's terms) | Pages, from Markdown in `storefront/content/pages/` |
| `/sitemap.xml`, `/robots.txt`, `/feeds/google.xml` | For search engines |
| `/stripe/webhook` | Stripe events (signature checked) |

## Data model (SQLite)

- `products`:
  - id, sku (unique), slug (unique), title, kind (`sealed`, `single`, `accessory`, `bulk`);
  - language, set_code, set_name, card_number, rarity, finish, condition;
  - description_md, price_cents, compare_at_cents, stock, max_per_order, visible;
  - weight_oz, length/width/height_in, ship_class;
  - tcgplayer_product_ids (text, `|`-separated), created_at, updated_at.
- `product_images`: product_id, file name, alt text, sort order.
- `categories`, `product_categories`, `tags`, `product_tags`: carry over the rules in
  `docs/store_category_tree_proposal.md` and `docs/store_tag_policy.md`.
- `orders`:
  - id, number (`P6-2026-0001` style; `P6T-...` for Stripe test mode), status (`pending`,
    `paid`, `shipped`, `refunded`, `partially_refunded`, `cancelled`, `expired`, `disputed`);
  - email, name, shipping address (JSON);
  - subtotal, shipping, tax, discount, total (cents);
  - Stripe session ID and payment intent ID;
  - created_at, paid_at, shipped_at, carrier, tracking_number, notes.
- `order_items`: order_id, product_id, sku, title and unit price **as sold**, quantity.
- `stock_movements`: product_id, change (+/−), reason (`sale`, `reservation`, `release`,
  `restock`, `adjustment`, `tcgplayer_sale`), reference, at. Stock on the product row always
  equals the sum of its movements; a test checks this.
- `newsletter_subscribers` (later): email, source, consent_at, confirmed_at,
  unsubscribed_at.
- `webhook_events`: Stripe event ID (unique) and when it was handled, so a repeated delivery
  does nothing twice.

Prices are stored in cents. All times are UTC in the database, shown in Mountain Time.

## Checkout and orders

1. **The shopper clicks Checkout.** The browser sends the cart (SKUs and quantities only) to
   `POST /checkout`.
2. **The server rebuilds the order from the database.** It never trusts prices sent by the
   browser. It checks stock, creates a `pending` order and **reserves** the stock for 30 minutes
   (a `reservation` stock movement).
3. **The server creates a Stripe Checkout Session:**
   - `mode=payment`, line items with the database prices;
   - shipping address collection (US);
   - shipping options for the cart's shipping class;
   - `allow_promotion_codes`;
   - order number in `metadata`;
   - `expires_at` = 30 minutes;
   - for orders over a set amount (setting, about $150 to start), the session asks the card's
     bank for **3-D Secure** (`payment_method_options.card.request_three_d_secure=any`).
     This moves most fraud chargebacks to the bank.
4. **The shopper pays on Stripe** and returns to `/order/thanks?session_id=…`.
5. **`checkout.session.completed` (paid):**
   - the order becomes `paid`, and the reservation turns into a `sale`;
   - Discord alert; Stripe sends the receipt.
   
   **`checkout.session.expired`:** the reservation is released. **`charge.dispute.created`:** the
   order is marked `disputed`, with a Discord alert. **`charge.refunded`:** the refund is recorded.
6. **Missed webhooks:** if the server was down, Stripe retries webhooks for up to 3 days. A
   reconciliation job also runs at start-up and every 15 minutes. It lists recent Checkout
   Sessions from the Stripe API and applies any it missed, so no paid order is lost.
7. **Shipping:**
   - the owner buys labels in Pirate Ship from the CSV export, then enters tracking in the
     admin;
   - the shopper gets a shipping email from admin@poke6s.com via Microsoft 365 SMTP;
   - SMTP AUTH may need switching on for that mailbox.
   - **Review request (owner, 2026-11-20):** 5 days after shipping, the reconcile job sends one
     "How did we do?" email with the link to the shop's Google Business Profile reviews
     (`orders.send_review_requests`; between 9 am and 8 pm Utah time; live orders still marked
     shipped, so not refunded or disputed; skipped for addresses that unsubscribed from the
     list; orders shipped more than 19 days ago are never asked). Every customer is asked
     and nothing is offered for a review (Google's rules, FTC 2024 fake-review rule).
8. **Development uses Stripe test mode** and the Stripe CLI for webhooks. **Switching to live
   keys is the owner's call** (it reaches real customers and money).

**Overselling with TCGplayer:** if a product is listed both here and on TCGplayer, the same item
can sell twice. At launch, follow the stock split the owner chooses (decision D1). The
reconciliation CSV and a "sold on TCGplayer" stock adjustment cover the rest. A rare double sale
is refunded.

## Sales tax

Decided by the owner on 2026-11-05, after the Utah State Tax Commission call (D2):

- **Stripe Tax adds sales tax on top at checkout** (`STOREFRONT_TAX_MODE=stripe`). Prices on the
  site are before tax. Stripe charges tax only where the account is registered: Utah.
- **Utah orders:** Stripe uses Utah's sourcing rule, which taxes in-state sales at the seller's
  location, so every Utah order pays the South Jordan rate. Checked in the sandbox on
  2026-11-05: $130 to South Jordan or Salt Lake City adds $9.69 (7.45%); to Las Vegas, $0.
- **Out-of-state orders:** no tax. Other states don't require us to collect until sales into
  them are far above our size; recheck yearly (Stripe Tax shows how close each state is).
- **Cost:** about 0.5% of each taxed order (owner OK'd Stripe handling tax, 2026-11-05).
- **Set-up, once per mode** (sandbox done 2026-11-05; live at activation): business address and
  default product type (General - Tangible Goods), then Tax -> Registrations -> United States ->
  Utah. Without the registration Stripe calculates $0.
- **Tried and dropped:** a free fixed Utah rate. Checkout no longer accepts per-state "dynamic"
  tax rates, so it can't skip out-of-state orders.
- **Records:** each order stores the tax charged (`orders.tax_cents`); Stripe Tax's reports give
  the figures for the Utah return (likely annual). The Phase 3 admin report totals them too.

## Shipping

- US only at launch. International later, with the owner's OK; it adds customs forms.
- **Shipping classes** on each product:
  - single card: plain envelope with tracking or bubble mailer;
  - small sealed: packs, small boxes;
  - large sealed: booster boxes, ETBs, collection boxes;
  - accessory.
  
  The cart uses the largest class present. Rates and the free-shipping threshold are settings
  (decision D3).
- **Signature confirmation and tracking on every order** (owner, 2026-11-11; was orders over $150
  from 2026-11-09; chosen when buying the label, so it isn't a store setting), to protect against "never arrived" disputes. Shipping
  insurance for the full value on orders over $100 (owner, 2026-11-09), also chosen per label.
- **Handling time:** orders ship within **1 business day** of payment (owner, 2026-11-09).
- **Lost packages** (owner, 2026-11-09): lost in transit (never shown delivered) gets a
  replacement or a full refund, the customer's choice; marked delivered but missing gets help
  with the carrier claim, not a replacement.
- Policies on `/shipping` and `/returns` state handling time, carriers, damage claims, returns
  window and condition rules.

## Content and ownership

- Page text and articles are Markdown files in `storefront/content/`, committed to git. The repo
  is public, so nothing private goes there.
- **Product photos, orders, customer emails and the database live under `data/storefront/`.**
  They're never committed (personal data and business data).
- **Backups:**
  - a nightly copy of `store.db`, using SQLite's online backup, plus the images folder to a
    second disk;
  - keep 30 days;
  - document the restore steps in `docs/operator_runbook.txt`.
  - Done 2026-11-12 (security review item 9, ahead of Phase 3): `storefront/tools/backup_store.py`,
    cron 03:15, into `data/backups/storefront/`; off the machine through the Proxmox Backup
    Server's VM backups and a nightly mirror to the Synology NAS.
- Look and feel: decision D4. Default: the market site's colors and type
  (`scripts/dashboards/desktop_theme.css`), so the two sites feel like one brand.

## Security and privacy

- **Secrets in `.env` only, never in code, logs or commits:**
  - `STRIPE_SECRET_KEY`, `STRIPE_WEBHOOK_SECRET`;
  - `STOREFRONT_BASE_URL`;
  - `STOREFRONT_SMTP_USER`, `STOREFRONT_SMTP_PASSWORD`;
  - `STOREFRONT_DISCORD_WEBHOOK` (or reuse the existing alerts webhook).
- **Webhooks:** every request is checked against the Stripe signature; event IDs are stored so
  repeats are ignored.
- **The public app can't change products or orders.** Only the admin app, on the LAN port, can.
- **Form protection:** CSRF tokens on admin forms; rate limits on `/checkout` and
  `/order/status`.
- **PCI:** with Stripe's hosted Checkout we're in the lightest category (SAQ A). Our pages never
  load card fields.
- **Privacy policy:** says what we keep (name, email, shipping address, order history), why, and
  for how long; and that Stripe processes payments.

## Moving off Squarespace

1. **Before 2026-11-14 (owner):** the export steps in `docs/storefront_current_site.md`.
2. **From 2026-11-14 until launch, as a stopgap (decision D5):** forward `poke6s.com` to
   `poke6s.tcgplayerpro.com` (or to market.poke6s.com) in the Squarespace Domains panel, so
   the address never shows an error.
3. **Import the product export** into the new database:
   - keep SKUs;
   - turn Squarespace slugs into the redirect list;
   - copy the images;
   - set visibility from current stock.
4. **Launch:** point `poke6s.com` at the tunnel; check redirects, sitemap, a live test order
   (refunded), emails and Discord alerts. Submit the sitemap to Google Search Console and the
   feed to Merchant Center.
5. **After launch:**
   - switch the market site's buy button to the new store;
   - remove the Squarespace price sync from cron (`deploy/crontab.txt`, runbook);
   - retire the Squarespace-only scripts, or keep the parts reused for intake;
   - update `docs/project_status.md`, `docs/operator_runbook.txt`, `docs/data_flow.txt` and
     `docs/api_routes.md`.

## Order of work

Each phase ends with something that works and is tested. The owner reviewed the plan and helped
complete Phase 0's account and DNS work before launch.

**Phase 0: accounts, DNS and stopgap (owner + Claude; complete)**
- Squarespace exports saved and auto-renew turned off.
- Domain forwarding stopgap completed before launch.
- Cloudflare account and DNS move:
  - copy every record, especially the Microsoft 365 mail records;
  - check mail still flows before and after;
  - this also fixes the existing home-IP item in `docs/todo.txt`.
- Cloudflare Tunnel for market.poke6s.com first (proves the setup), then poke6s.com at launch.
- Stripe account configured; live Checkout launched 2026-11-13.
- *Completed:* mail works and both sites run through the tunnel.

**Phase 1: catalog site (Codex; launched 2026-11-11)**
- `storefront/` app, Dockerfile and compose service; health endpoint; settings from `.env`.
- SQLite schema with migrations (plain SQL files, applied in order at start-up).
- Import from the Squarespace export and the intake CSVs; images resized to WebP.
- Pages: home, shop with filters, search, category, set, product, Markdown pages, 404.
- Market reference JSON written by the market app, shown on product pages.
- SEO basics: sitemap, robots, canonical, JSON-LD, Open Graph; redirects CSV.
- Tests: import, slugs, filters, redirects, sitemap, structured data.
- *Completed:* the full catalog browses correctly on phone and desktop and is live at
  poke6s.com. Checkout followed in Phase 2.

**Phase 2: cart and Stripe checkout (Codex; launched 2026-11-13)**
- Cart, `/checkout`, reservations, the Stripe session, webhook handler, reconciliation job,
  thanks page, order status page.
- Shipping classes and rates (settings), 3-D Secure rule, promotion codes.
- Sales tax per decision D2.
- Discord alerts; shipping email through Microsoft 365 SMTP (test mailbox or test mode).
- Tests: price tampering rejected, stock never below zero, reservation expiry, repeated
  webhooks, missed-webhook reconciliation, tax lines, shipping-class choice.
- *Done when:* a Stripe test order goes from cart to paid to shipped email, and stock and the
  order record match.

**Phase 3: admin and operations (Claude, 2026-11-14 to 2026-11-25; complete)**

Built in steps, each merged and used before the next (owner, 2026-11-14: "go slow and do
this properly"):

1. Foundation: the separate app on :8011, the network walls, sign-in, Overview. **Done
   2026-11-14.**
2. Orders: list and detail; mark shipped with tracking (sends the email), resend, notes.
   Replaces `orders_cli` for daily use. **Done 2026-11-19**, with packing slips moved here
   from step 3 (the first real order needed one) and address corrections (the customer's
   address failed USPS validation).
3. Shipping: Pirate Ship CSV export of unshipped orders (signature confirmation on every
   order), upload of Pirate Ship's tracking export (marks shipped, sends the emails), packing
   slips. **Done 2026-11-19**: the Shipping page, plus each product's packed weight and box
   (packing slips came in step 2). Signature confirmation is ticked per batch in Pirate Ship;
   its import can't set it.
4. Refunds: full or partial through Stripe, restock optional. Needs the admin's own
   restricted Stripe key with Refunds write; the public store's key stays unable to refund.
   **Done 2026-11-19**: "Refund or return" on the order page, a refund email, and a partial
   refund on an unshipped order keeps it in To ship.
5. Products and stock: price, stock and visibility; every change logged with a reason; add
   products and photos. **Done 2026-11-19** (price, stock and visibility; then 5b: adding products,
   details and photos).
6. Pricing: `tools/reprice.py` as a page, preview before apply. **Done 2026-11-19.**
7. Reports: Utah sales tax, TCGplayer reconciliation, bookkeeping export (columns agreed with
   the owner first).
   **Done 2026-11-22**: `/reports` in the admin (storefront/README.md, "Reports page").
8. Market site clean-up (D11): retire the two Squarespace-era tools, repoint Supplier
   Profitability, update the market Admin page.
   **Done 2026-11-20**: both pages and their eight routes removed (old addresses redirect to
   `/admin`); Supplier Pricing and Profitability read store prices from `store.db`; the market
   Admin page links the store admin and poke6s.com.
9. (Owner, 2026-11-20: approved) Make the three sites feel like one: shared header and look,
   one Poke6s account, one owner home; the store admin stays on the home network. Possibly
   bigger: fold market.poke6s.com into poke6s.com (todo "[idea] Bigger, a project of its own").
   9a (one look) done 2026-11-20. Option B (market owner tools into the admin) done 2026-11-22.
   9c (one owner home) done 2026-11-23: the admin Overview lists open bug reports and owner
   links.
   9b (one Poke6s account, owner chose 2026-11-23 to keep market.poke6s.com and share the
   sign-in): stage 1 done 2026-11-23: the market sets an HttpOnly `poke6s_session` cookie for
   .poke6s.com at sign-in; the store reads it against the market's sessions (read-only,
   `storefront/app/accounts.py`); "Sign in" / "Account" in the store header; `/account` lists
   the orders placed with the account's email. Stage 2 done 2026-11-23: a wishlist (♡ on product
   pages, a plain form; listed on /account; `app/wishlist.py`, migration 009; dropped when the
   account is deleted on the market). Stage 3 done 2026-11-25: support on /contact and from each
   order on /account: email, Discord ("often the fastest") and a message box (`app/support.py`,
   migration 010) that pings Discord with the message number only and lists on the admin
   Overview with Reply and Mark answered; answered messages deleted after a year. (Planned as:
   support (email,
   Discord, and a message box that lands on the admin Overview and pings Discord).

Original scope:
- LAN-only admin: products and photos, stock adjustments, orders, ship with tracking, refunds. Rules: "How it fits
  together" (own app, own LAN-only port, refuses tunnel traffic).
- Exports: Pirate Ship CSV, packing slips, TCGplayer reconciliation, sales-tax report,
  bookkeeping CSV.
- Nightly backup and restore steps; runbook section; cron or systemd entries in `deploy/`.
- *Done when:* the owner can run a day's orders from the admin alone, and a restore from backup
  has been tested.

**Launch (owner + Claude):** content review (policies, About), live Stripe keys, DNS to the tunnel,
live test order, Search Console and Merchant Center, then the "After launch" steps above.

**Phase 4: content and reach (Claude, 2026-10-31 to 2026-12-01; complete)**
- Articles: the pages and the 10 old posts were brought forward and built 2026-10-31.
- Social cards per article: done 2026-11-26.
- Google Merchant Center feed: built 2026-11-26. The owner set up Merchant Center on 2026-11-30;
  the first Diagnostics check is due about 2026-12-08.
- Market site buy button switched to the new store.
- Newsletter: not built. Only if the owner asks for it (D9).
- New posts and the rest of the routine moved to "Ongoing".

**Phase 5: Poke6s binders (in progress since 2026-12-04; decisions below)**

Poke6s's own zip binders, made in limited runs by an overseas binder factory in our colours.
The factory's custom samples arrived and passed the owner's check (2026-12-04). Supplier names,
quotes and costs are kept in the git-ignored `docs/private/binder_suppliers.md`. The earlier
groundwork is on branch `storefront/binders` (2026-11-14, not merged); it gets rebuilt on
current main.

*Done when* (owner, 2026-12-04). The phase ends when the store is ready to sell binders. The
factory, samples and production runs are business work, tracked in the owner's business to-do
list, not here.
1. The `storefront/binders` work is rebuilt on current main, tested, merged and deployed.
2. `/binders` shows the real designs with sign-up lists. The demo designs are deleted.
3. The store can sell one design in several sizes, each with its own price, page count and
   stock. Each size is in stock, on pre-order (with a ship-by date) or made-to-order (with a
   lead time), through cart, checkout, emails and the admin.
4. The pre-order rules are built and written into Terms, Shipping and Returns:
   - an order holding a pre-order ships when everything in it is ready;
   - if the ship-by date slips, the buyer may cancel for a full refund (FTC mail-order rule).
5. At least one real design is open for pre-order, at a price checked against its full cost
   (never at a loss).

*Decisions* (owner, 2026-12-04)
- **How binders are sold.** Free sign-up lists first, one per design and size. Paid
  pre-orders open only once there's a factory quote and a firm ship date. The lists show how
  many of each design and size to order. The factory minimum is per colour and per size.
- **Pages show no price** until the quote arrives: "Price announced when pre-orders open."
- **Limit: 2 per household per design** once pre-orders open.
- **Sizes on every list: 9 and 12 pockets** (owner, 2026-12-04; the 4-pocket was dropped
  before anyone signed up). Pages open on the 9-pocket. A size is ordered only when its list
  justifies a run. Page count is set per size, not per design. ME2.5 is 12-pocket only.
- **Design rules** (store rule: no licensed artwork). Solid colours only on the parts the
  factory colours: shell, edge binding, zipper tape, zipper pull, lining and pages. No
  characters, logos, set symbols, patterns or official set names or codes.
  - The spine carries the era code only, upright and stacked in the middle in gold foil
    (`SV` over `6.5`), owner 2026-12-04. No word from the set's name: those words are part of
    the official set names.
  - Naming follows Vault X's convention (owner, 2026-12-04): the product title is the code
    ("SV6.5 Zip Binder"), with no set name and no "Pokémon"; the description names the set as
    "Inspired by the *Shrouded Fable* expansion for the Pokémon TCG"; the store's line filter
    says Pokémon. Page addresses are the code (`/binders/sv6-5`). No set logos or symbols.
  - Branding: a Poke6s mark pressed (debossed) into the back cover, bottom centre, not gold
    (owner, 2026-12-04: gold would be gaudy). Nothing on the front cover.
  - Other brands' games are described as "for KPDH cards" or "for Lorcana cards", never as
    official.
  - Other binder makers (owner, 2026-12-04): using the same colours as a competitor is fine
    (a teal edge, say). What we must not do is copy one of their designs: the whole
    colourway, the spine layout or the packaging.
- **First designs.** Two sampled designs: **Fry Day** (red and yellow, for the yearly
  fast-food promo sets) and **Jack-o'-Lantern** (purple and orange, for the Halloween sets).
  Their names avoid other companies' trademarks.
- **Also on sign-up lists at launch,** with drawn colour art until samples exist:
  - Pokémon sets with no dedicated binder elsewhere: SV3.5, SV4.5, SV6.5 and SV8.5
    (151, Paldean Fates, Shrouded Fable, Prismatic Evolutions);
  - the KPDH colourways (HUNTR/X, Demon World, Saja Boys, Saja Boys Demon).
  - **ME2.5** (Ascended Heroes; owner, 2026-12-04): a master-set binder, 12-pocket only, 28 pages
    (672 cards). That's two pages more than the usual 624-card XL, which buyers say can't fit
    the full set with its promos. Comic-book primary colours from the set's own box (owner's pick, 2026-12-04: blue shell,
    yellow edge, green zipper, yellow pull, red lining, yellow spine lettering): fine for a
    specialty set,
    because three colours is a guideline, not a rule (owner, 2026-12-04).
  - Lorcana is held back (owner, later on 2026-12-04): its 14 colourways are rough drafts and
    get refined first. They are not needed to finish Phase 5.
- **Pictures.** Fry Day and Jack-o'-Lantern use the owner's photos of the real samples.
  Designs without a sample use the owner's AI mock-ups (front, open, zipper, spine, back),
  captioned "Mock-up images, for reference only. The finished binder may look slightly different, and we'll replace these with photos of the real binder as soon as we can." (wording changed 2026-12-12, owner) The drawn
  cover stays as the fallback for designs with neither. Mock-ups must show nothing the binder
  won't have (no set names, logos or artwork).
- **Binders only.** Accessories (spine tags, keychains, a deep storage shelf) are ideas in
  `docs/todo.txt`, not part of this phase.

**Phase 6: video and voice (future; owner, 2026-11-30)**

The owner is starting YouTube videos again. Each video is a companion to an article, not a
page of its own. A cloned voice lets voice-overs go on when the owner is unwell, and lets
narrated videos be rebuilt when the site changes.
1. Voice-over maker. **Done 2026-11-30**, on the Ollama server (http://192.168.1.217:7861,
   home network only).
   - It runs Chatterbox TTS, which has an MIT licence. It clones a voice from a 15–30 second
     sample, and its guided set-up tab checks the recording and plays a test line.
   - Details are in ISI-Knowledge, `docs/systems/ollama/media-tools.md`.
   - Owner: record and save the sample on a day the voice is normal, then compare the test line
     with the real sample.
2. Videos in articles, built when the first video is posted.
   - A click-to-play block near the top of the matching post: the thumbnail shows first, and
     YouTube's player (youtube-nocookie.com) loads only on click. This needs `frame-src` in the
     store's CSP.
   - VideoObject structured data, so Google can show the video in search.
   - The YouTube description links back to the post, and the channel is linked in the footer
     and on About.
   - A /videos page once there are enough of them.
3. Narrated walkthroughs that rebuild themselves.
   - Each video's script is a text file split into steps, each with on-screen actions and the
     words to say.
   - Playwright records the real site doing the actions, the voice-over maker reads the words,
     and ffmpeg (free) joins them. Each step stays on screen until its narration ends, with
     optional subtitles from the same text.
   - When the site changes, rerun the build. A step whose page changed stops the build and is
     named.
   - Candidates: how to use the market tools, wishlist and account, ordering and shipping.
   - The same pipeline can serve the owner's other projects.
4. Better voice, only if the quick clone falls short.
   - The owner records about 30 minutes of clean speech on good days (same room and mic, a mix
     of article text, card names, numbers and prices), kept private and off the public repo.
   - Then fine-tune a model on it: community scripts exist for Chatterbox, but it may not fit
     the 12 GB GPU. The paid alternative is ElevenLabs' professional clone, which needs the
     owner's OK under "no new costs".

Rules: label videos as YouTube's rules require. Real footage of cards and products comes first;
the cloned voice narrates, and no AI video is used (WanGP was tried and removed on 2026-11-30).

## Ongoing (no end date)

Routine work for running the store. It isn't a phase and never "finishes"; the current items
are in `docs/todo.txt`.
- **Blog posts:** 2–3 a week (owner, 2026-11-20). Drafts are written from current prices, and
  every number is refreshed before a post goes live (`docs/blog_guide.md`). Old posts' numbers
  are refreshed when they're promoted again.
- **Listings:** the owner's notes on each listing, larger photos for the small ones, packed
  weights as items ship, and UPC/JAN barcodes as products are handled (Google matches products
  better with them).
- **Merchant Center:** check Diagnostics after changes to the feed or the products, and fix any
  disapprovals.
- **Pricing:** review the admin's Pricing page. Re-type TCGplayer sales numbers on Best buys
  before each supplier order.
- **Month end:** download the Reports page's two files into the books.
- **Watch:** #bug-reports, support messages on the admin Overview, and Search Console.
- **Later, with Phase 6:** a YouTube upload with each companion post.

## Owner decisions

Reviewed with the owner on 2026-10-31. D2 decided 2026-11-05.

| # | Decision | Answer |
|---|---|---|
| D1 | Which stock is listed here and which on TCGplayer | **Decided:** our site lists sealed product and accessories; singles stay on TCGplayer. Revisit after launch |
| D2 | Sales tax method | **Decided (owner, 2026-11-05):** Stripe Tax adds tax on top at checkout; registered in Utah only, so out-of-state orders pay none. See "Sales tax" |
| D3 | Shipping | **Decided:** flat rate by shipping class, free shipping over a threshold. Free shipping over **$150** (owner, 2026-11-05, matching PokeNE). Flat rates (owner, 2026-11-11, from Pirate Ship costs with tracking and signature): **$10** for everything except boxes ticked "Oversize" in the admin (Costco bundles, premium collections: **$20**) (owner, 2026-11-25: a booster box ships in a 6x6x6 box for about $7.50, two for about $10; it was $20 for large sealed from 2026-11-11); live Pirate Ship rates at checkout are a later option |
| D4 | Look and feel | **Decided:** match market.poke6s.com (`scripts/dashboards/desktop_theme.css`) |
| D5 | poke6s.com from 2026-11-14 until launch | **Decided:** forward to `poke6s.tcgplayerpro.com` in the Squarespace Domains panel |
| D6 | When to move DNS to Cloudflare | **Decided:** soon (within a week or two), with Claude walking the owner through it, mail records double-checked |
| D7 | Admin access | **Decided:** home network only |
| D8 | Returns | **Decided:** sealed product accepted back **unopened in original wrap within 14 days**. The refund is issued **after the owner inspects the returned item**. Buyer pays return shipping unless we made an error or it arrived damaged. The policy page must state the inspection step |
| D9 | Newsletter | **Decided:** not in the first release; Phase 4 at the earliest |
| D10 | Singles on poke6s.com | **Decided (owner, 2026-11-14):** no singles for the foreseeable future (tried; too much time for the return). The market site's Singles Listing Intake is retired, and the admin handles sealed product and accessories only |
| D11 | Market admin tools | **Decided (owner, 2026-11-14):** the Squarespace Export Upload and Singles Listing Intake are retired; Supplier Pricing and Supplier Profitability stay on market.poke6s.com, with Profitability's store price read from the store database instead of the Squarespace mapping; Bug Reports, End of Day and Embed stay as they are (Dashboard Lab was deleted 2026-11-20, owner) |

## Rules for whoever builds this

- Read `AGENTS.md` first. Its rules apply here too:
  - work on a branch;
  - comment the non-obvious parts;
  - update docs in the same commit;
  - no new paid services without the owner's OK;
  - never commit `.env` or anything under `data/`.
- **Never touch anything live without the owner's go-ahead:** live Stripe keys, DNS, the
  Squarespace store, cron on the server.
- Tests: `docker-compose exec -T pokemon-momentum python -m pytest -q -p no:cacheprovider tests`
  for the market app. Give the storefront its own `storefront/tests/` with the same pytest
  setup, and add a `make test-storefront` target.
- **End every session the same way:**
  - commit, even partway, on a `storefront/...` branch;
  - update the todo items;
  - add a line to the Progress log below: date, agent, what was done, where it stopped, what's
    next.

  The next agent (Codex or Claude) starts from that line.

## Progress log

| Date | Who | What happened | Next |
|---|---|---|---|
| 2026-10-31 | Claude | Plan drafted with the owner; current site documented in `docs/storefront_current_site.md`; todo items added | Owner reviews this plan with Claude, then Codex starts Phase 1 |
| 2026-10-31 | Claude | Owner review: D1 and D3–D9 decided (see "Owner decisions"); D2 waits for the Utah call | Codex: Phase 1. Owner + Claude: Phase 0 (Squarespace exports, D5 forwarding, Cloudflare DNS) |
| 2026-10-31 | Claude | Phase 1 built and running locally on branch `storefront/phase1-catalog` (owner paused Cloudflare and other online changes): `storefront/` service on port 8010 (LAN), SQLite schema + migrations, importer (94 sealed/accessory products from the 2026-10-09 export, 30 visible, 151 photos copied from Squarespace's CDN as WebP), shop/search/category/set/product pages, market price + 30-day trend from `data/storefront/market_reference.json` (writer `scripts/build_storefront_market_reference.py`), sitemap, robots (blocked until launch), JSON-LD, Open Graph, 301 redirects, draft policy pages. 46 storefront tests + 3 writer tests pass; checked at 1920×1080, 1366×768 and phone with no console errors. **Stopped at:** Phase 1 done except the items in the next column | Owner: check the shop on a phone on the home network; review the draft pages in `storefront/content/pages/` (handling time in Shipping, tax-record years in Privacy). Then Phase 2 (cart + Stripe **test mode**). Not done: market reference in the daily job (cron, owner), re-import from the final pre-11-14 export, Google Merchant feed (Phase 4) |
| 2026-10-31 | Claude | Saved the old site before the plan ends (`storefront/tools/archive_squarespace_site.py`): page text, 10 Resources blog posts (missed in the first site survey) and 256 images, in the owner's records outside the repo. `docs/storefront_current_site.md` corrected; redirects added for `/new-page-1` and `/pre-order-interest` | Owner: where the blog posts go at launch (todo); compare draft policies with the old ones (6% cancellation fee). Re-run the script on the last day |
| 2026-10-31 | Claude | Articles brought forward from Phase 4 (owner): `/articles` list with category and tag filters, `/articles/<slug>` pages with BlogPosting JSON-LD, home page "Latest articles", sitemap; the 10 Squarespace posts imported to `storefront/content/articles/` (`app/article_import.py`) with their pictures; every old `/resources/...` address 301s to its new one. Storefront container now runs as the host user. 52 tests pass | Owner: read through the imported articles. Full review of all policy pages, terms and FAQs (they were adapted from another shop's, with permission) |
| 2026-11-05 | Claude | Phase 2 built locally on branch `storefront/phase2-cart` (migration `002_orders`): cart in the browser priced by the server (`POST /cart/quote`), `POST /checkout` with 30-minute stock reservations and a Stripe Checkout Session (US shipping, flat rate by largest class, free over $150, promotion codes, 3-D Secure from $150, Stripe Tax behind `STOREFRONT_TAX_MODE`), webhook with signature check and repeat protection, reconcile job (start-up + 15 min), thanks and order status pages, Discord alerts, order and shipping emails (SMTP or outbox), `orders_cli` (list/show/ship/reconcile). Checkout is off without a Stripe key and refuses live keys. 88 storefront tests pass (34 new); checked at 1920×1080, 1366×768 and phone | Owner: Stripe account (tonight), test keys in `.env`, one test order with card 4242…; D2 after the Utah call; shipping amounts (D3); Microsoft 365 SMTP for real emails. Then Phase 3 (admin) |
| 2026-11-05 | Claude | D2 decided: Stripe Tax (`STOREFRONT_TAX_MODE=stripe`), Utah registered in the sandbox and checked ($130 to any Utah address adds $9.69; Nevada $0). Unknown tax modes keep checkout off; cart and Terms say tax is added for Utah orders; checkout idempotency key made unique when order numbers repeat | Owner: register Utah in live-mode Stripe Tax at activation |
| 2026-11-09 | Claude | Owner reviewed the store rules and the text pages: all seven pages (About, Contact, FAQ, Privacy, Returns, Shipping, Terms) approved and no longer drafts, so they show without the draft note and are in the sitemap. Shipping filled in: ships in 1 business day, signature over $150, lost-package rules. Internal rules (insurance over $100, compliance, pricing) kept in the git-ignored `docs/private/store_operations.md` | Launch steps as planned |
| 2026-11-11 | Claude | **Catalog-only launch (owner).** DNS moved to Cloudflare (free plan; all records copied, mail records DNS-only and checked); Cloudflare Tunnel `poke6s-home` (connector = `cloudflared` service in docker-compose, token in `.env`) routes poke6s.com and www to `http://storefront:8010`; www and http redirect to https://poke6s.com. Checkout is off (`STOREFRONT_CHECKOUT` unset), so products show "coming soon" + Buy on TCGplayer. `STOREFRONT_BASE_URL=https://poke6s.com`; Google indexing on; visitor counts read CF-Connecting-IP. market.poke6s.com still reaches the home IP directly (DNS only) | Owner: Search Console (sitemap). Later: market.poke6s.com through the tunnel, Stripe activation + `STOREFRONT_CHECKOUT=1`, SMTP, Phase 3 admin |
| 2026-11-11 | Claude | Bare poke6s.com now on the tunnel (owner; www and apex both reach the store, old Squarespace paths 301). Google Search Console set up by the owner (property https://poke6s.com/, sitemap read: 68 pages); its numbers feed the "Google search" row of Grafana's Store dashboard (`scripts/monitoring/search_console.py`, read-only service account). Hosting and recovery steps in the runbook, "poke6s.com hosting" | Owner: Cloudflare "Always Use HTTPS". Storefront: answer HEAD requests. Then Stripe activation + `STOREFRONT_CHECKOUT=1` |
| 2026-11-11 | Claude | Shipping rates set (owner, D3): $10 singles, accessories and small sealed; $20 large sealed; free over $150. Tracking and signature confirmation on every order (Shipping page updated). Cloudflare "Always Use HTTPS" on. Order alerts to Discord channel 1569946385548050533 once its webhook URL is in `.env` | Owner: Discord webhook URL, Stripe activation, Microsoft 365 sending. Claude: backups, Stripe webhook, Phase 3 admin |
| 2026-11-13 | Claude | **Checkout live (owner).** Stripe live account activated; live webhook `poke6s-store-live` (same 6 events); a restricted live key (`rk_live_`: Checkout Sessions write; Charges, PaymentIntents, Events, Tax Registrations read); `STOREFRONT_ALLOW_LIVE=1`, `STOREFRONT_CHECKOUT=1`. Stripe Tax Utah registration active from 2026-11-13 (the dashboard had scheduled it for 2027-01-01, so it was recreated through the API). A real order (one pack, $0.74 Utah tax) paid and refunded through the webhook; stock put back by hand (refunds don't restock, D8) | Owner: the Utah account number on the Stripe registration when the Tax Commission letter arrives. Claude: Phase 3 admin (restock on returns) |
| 2026-11-14 | Claude | Marketing emails (owner): `app/mailing.py` + `templates/email/marketing.html`, sent with `orders_cli mailing` (preview, test copy, send). Every email: reason for receiving it, one-click unsubscribe (`/unsubscribe/<token>` and List-Unsubscribe headers), business postal address (`STOREFRONT_POSTAL_ADDRESS`, refused without it). Privacy page updated: the list is for store news, not only the opening. Nobody had joined the opening list, so no opening email was sent. market.poke6s.com's "Our store" button now opens the product's poke6s.com page, shown only when it's in stock there. Single packs keep the $10 small-sealed rate (owner) | Owner: postal address in `.env` before the first mailing; notes on individual listings |
| 2026-11-14 | Claude | **Phase 3 step 1: store admin foundation.** `storefront/admin/`: its own app and container (`poke6s-storefront-admin`) on http://192.168.1.240:8011/, LAN address only, own Docker network (cloudflared can't reach it), refuses Cloudflare headers and non-private addresses; password sign-in (PBKDF2 hash in `.env`, set with `python3 -m storefront.admin.passwd`), 30-day signed cookies, form tokens, same-origin check, lockout with Discord alert. Overview: to ship (late after 24 h), month net sales (live only), email retry/failed queue, last backup, disputes, sold-out products on show, store set-up. Deploy script starts and checks both containers. Owner decisions D10 (no singles) and D11 (market tools) | Owner: set the admin password. Claude: step 2, Orders |
| 2026-11-19 | Claude | **Phase 3 step 2: Orders.** First real order (P6-2026-0006, 2026-11-18) showed what was missing, so: Orders list (tabs, search), order page (items, address, customer, Stripe link, timeline), mark shipped with tracking (says whether the email went, went to the outbox or is queued; `orders_cli ship` now says so too), resend emails, dated owner notes, address correction for paid orders (old address kept in notes; Stripe keeps the original), packing slip PDF with a gift version (reportlab added, pinned). Overview links to orders | Owner: a sample Pirate Ship export for step 3. Claude: step 3, Pirate Ship export and tracking upload |
| 2026-11-19 | Claude | **Phase 3 step 5 (first half): Products and stock.** Products list (tabs, search, price vs market, stock), product page with price (reason required; changes over 50% need a tick), shown/hidden, featured, per-order limit, and stock: Received, Sold on TCGplayer, Counted (open checkouts left alone). Every change in the product's history: stock_movements for stock, new `product_changes` table (migration 005) for the rest; reprice.py logs there too. Phone layout no longer scrolls sideways on any admin page | Claude: 5b, add products and photos. Owner: Pirate Ship sample (step 3), refund key (step 4) |
| 2026-11-19 | Claude | **Phase 3 step 5b: add products, details, photos.** Add page with "Check and fill in" from TCGplayer IDs (title, kind, language, set, market price) and a warning when the store already has a product with that ID; new products start hidden. Detail edits (address and SKU never change), photo upload (checked to be real JPEG/PNG/WebP, 15 MB, 12 per product), main photo, remove. All logged in product_changes (migration 006 widens it). Found while testing: ENG-PO-ETB is hidden with 3 in stock | Owner: show the hidden in-stock products that should sell. Claude: step 6 (pricing page) |
| 2026-11-19 | Claude | **Phase 3 step 6: Pricing page.** `/pricing` runs reprice.py's rules (now shared as `plan()`/`apply()`; command-line output unchanged, checked against the live data) with a preview: tick what to apply, each change logged as "repricing"; lines that changed meanwhile are skipped. Costs come through a read-only mount named in `.env` (`STOREFRONT_COSTS_DIR`) and are never shown. Today's preview: 9 prices would change, owner to review | Owner: review and apply the 9. Claude: step 7 needs the bookkeeping columns |
| 2026-11-19 | Claude | **Phase 3 step 3: Shipping through Pirate Ship.** `/shipping`: paid orders out as a CSV for Pirate Ship's spreadsheet import (its field names; weight from each product's packed weight, box size for one-item orders; no email column, the store sends its own tracking email; orders marked "in a file" so a second label isn't bought by mistake), and Pirate Ship's shipments CSV back in with a preview (order number found in any cell, tracking from the "tracking" column, other sales' labels ignored, voided labels and Excel-mangled numbers refused) before marking the ticked orders shipped. Product page gains "Packed for shipping" (weight and box, logged). Migration 007. Pirate Ship's export columns aren't documented, so the reader is forgiving; the first real export confirms it | Owner: save packed sizes for the products you ship most (only 16 of 95 have a weight, from Squarespace); upload the first real shipments export and say if anything didn't match. Claude: step 4 once the refund key exists |
| 2026-11-19 | Claude | **Phase 3 step 4: Refunds and returns.** Order page "Refund or return": any amount up to what's left through Stripe with the admin's own restricted live key (`STOREFRONT_ADMIN_STRIPE_KEY`, passed to the admin container only; checked: refunds, charges and payment intents allowed, customers, balance and checkout refused), recorded at once through `record_refund` (the webhook then stays quiet), a refund email, a dated note; returned units put back as `restock` movements referenced `Return <order>`, never more than sold. Idempotency key per order/refunded total/amount; disputed and test orders refused. A partial refund on an unshipped order now leaves it paid (it used to drop out of To ship) | Owner: the first real refund confirms the key's write access. Claude: step 7 once the bookkeeping columns are agreed; step 8 needs nothing |
| 2026-11-20 | Claude | **Phase 3 step 8 (D11): market site clean-up.** Squarespace Export Upload and Singles Listing Intake removed from market.poke6s.com with their routes, pages and tests (`/pricing-upload` and `/single-listings-upload` now 301 to `/admin`); Supplier Pricing and Supplier Profitability take the store price from `data/storefront/store.db` (read-only, `load_store_prices()`) instead of the Squarespace mapping CSV; market Admin page's store section links the store admin and poke6s.com; runbook "Store Pricing Ops" rewritten. The Squarespace scripts stay in `scripts/` unused | Owner: decide step 9 (one site). Claude: step 7 once the bookkeeping columns are in |
| 2026-11-20 | Claude | **Phase 3 step 9a: one look.** The Poke6s bar (Shop / Market, and Admin in the admin), same colours and size on all three sites: store `base.html` + `store.css`, admin `base.html` + `admin.css`, market `site_shell.js` (every page that loads it) and `mobile_app.html` (own copy). Checked at 1920, 1366 and phone width: no page scroll on the desktop app, no sideways scroll, no console errors. `docs/market_inventory.md` drafted: every market part with a suggested home and three ways to go | Owner: pick A, B or C in the inventory. Claude: count app views by `?list=`; 9b waits for the domain decision |
| 2026-11-20 | Claude | **Market option B, first piece: Binder Art Maker moved to poke6s.com/binder-art** (owner chose option B in `docs/market_inventory.md`). Store page in the store's own header and footer (`app/binder_art.py`, `templates/binder_art.html`, `static/binder-art.js` + `.css`); jsPDF and JSZip self-hosted in `static/vendor/` (same pinned versions, checked byte for byte against npm) since the store's CSP allows no other script hosts; this one page's CSP adds `blob:` images for the visitor's own picture. Set logos from `images/logos/` (new read-only mount on the store container) named from `data/extracted/pokemon_groups.csv`. Market `/binder-art` 301s to it; its logo route and page removed; Learn menu, desktop home and Collector Hub link to the store. Sitemap and footer list it. Checked at 1920, 1366 and phone width: upload, logo, PDF and ZIP work, no console or CSP errors | Next B pieces: Collector Hub and Placeholder Library |
| 2026-11-20 | Claude | **Option B, second piece: Collector Hub moved to poke6s.com/collector-hub.** Server-rendered store page (`app/collector_hub.py` holds the six resources and their wording; `templates/collector_hub.html`), no script. Its tiles still open the market's `/collector-assets/...` and `/placeholder-downloads/...`; a market test checks every one of those links against the market's manifest and download list. Market `/collector-hub` 301s to it; old page and its page-contract test removed; Learn menu, desktop home, Placeholder Library and Dashboard Lab link to the store. Sitemap and footer list it. Checked at 1920, 1366 and phone width; all 15 links answer | Next: Placeholder Library (needs the "TCG Placeholders" files served by the store) |
| 2026-11-20 | Claude | **Trust lines and the Google review request.** Product pages list the owner's facts under Add to cart (ships within 1 business day; bubble wrap in a cardboard box; tracking and signature on every order; selling since July 2025), also on About and Shipping. Five days after an order ships, one "How did we do?" email links to the Google Business Profile's reviews (migration 008, `orders.send_review_requests`, run by the 15-minute job). `STOREFRONT_POSTAL_ADDRESS` is now passed into the container (docker-compose), which marketing emails needed | Owner: confirm the Business Profile's details and website |
| 2026-11-20 | Claude | **Option B, third piece: Placeholder Library moved to poke6s.com/placeholders**, with every print page, checklist and CSV. The store serves them itself from the main checkout's "TCG Placeholders" folder (new read-only mount), which the nightly sync rebuilds, so updates need no deploy. Generated pages get a per-page CSP allowing only their own inline scripts by hash. Collector Hub tiles now open store files. Market `/placeholders`, `/collector-assets/...` and `/placeholder-downloads/...` 301 to the same names here; the manifests and the old page were removed. Sync fix: promos whose catalog name gives no set are matched to a sealed product naming them in brackets (MEP115/116 were filed under 30th Celebration; they come in Delta Reign blisters). Checked at 1920, 1366 and phone width; 200 linked pages and files answer; checklist ticks save under the CSP | Next: owner tools into the admin |
| 2026-11-22 | Claude | **Option B, owner tools: Supplier Pricing moved into the store admin** ("Suppliers" tab, "Enter a quote"; `admin/supplier_quotes.py`). Paste a price list, check SKUs, save as one quote; three plain form posts, no script. The quote ledger and the name-to-SKU list moved to `data/storefront/` so the admin can write them. Screenshot OCR not carried over yet. |
| 2026-11-21 | Claude | **Option B, owner tools: Supplier Profitability moved into the store admin** ("Suppliers" tab, `admin/supplier_profit.py`). Same maths as the market page, server-rendered GET form (no script, so the admin CSP is unchanged); reads `data/supplier_quotes.csv` and `data/market_prices_latest.csv` through the existing read-only mount and the store price from the products table; JPY/USD from Frankfurter (free, cached an hour). Market `/supplier-profitability` 302s signed-in admins there; its data and FX routes removed | Next: Supplier Pricing (quotes file must move somewhere the admin can write; tesseract.js needs a local copy) |
| 2026-11-22 | Claude | **Phase 3 step 7: Reports.** Admin `/reports` (Reports tab): one Utah-time month of live orders. Downloads: Sales in the books' Utah worksheet columns (refunded orders 0.00, "no (refunded)"), and Stripe money: each charge and refund dated in the month with Stripe's fee, net and expected payout date, plus a TOTAL line for the payout gross-up (fees read with the admin key through `StripeClient.list_charges`; that key can't read payouts). The page adds Utah tax totals (month and year to date) and the month's "Sold on TCGplayer" stock changes. November checked against Stripe: four orders, all refunded, $6.80 in fees | Owner: download November's files into the books at month end |
| 2026-11-25 | Claude | **Step 9a finished, email sign-up, nightly repricing.** The Poke6s family footer strip closes the store, the admin and the market (phone app: links in its legal line). "News and restocks" sign-up in every store footer now that checkout is on. `reprice.py` runs nightly at 03:30 (`run_store_reprice_host.sh`) and now enforces the rules file's `min_price` as well as break-even; stale market prices change nothing | Owner: watch the first Discord repricing posts |
| 2026-11-25 | Claude | **Shipping $10 for everything but oversize boxes** (owner, D3): large sealed dropped from $20, since one booster box ships for about $7.50 and two for about $10 via Pirate Ship. A new "oversize" class ($20, migration 012) is ticked per product on the admin's Details panel, for the Costco bundles and premium collections. Free over $150 unchanged; Supplier Profitability's outbound label default is now $7.50 | Owner: consider raising the free-shipping line, since free orders now cost the label |
| 2026-11-26 | Claude | **Phase 4: Google Merchant Center feed** at https://poke6s.com/feeds/google.xml: all 47 visible products (each needs a photo), price, stock, new/used, brand Pokémon (not on accessories), barcode or `identifier_exists` no (no product has a barcode yet), product type ("Booster box > Japanese"), and one-unit US shipping as checkout charges it ($10, $20 oversize, free from $150). Empty while checkout is off | Owner: add the feed in Merchant Center (scheduled daily fetch), set returns, handling time and tax there; add UPC/JAN barcodes on products over time |
| 2026-11-26 | Claude | **Phase 4: social cards per article.** Each article's og:image/twitter:image is now a drawn 1200×630 card (`app/social_cards.py`, `/cards/articles/<slug>.png`): category, title, the cover photo faded in on the right (posts without a cover show their description), Poke6s logo and poke6s.com. Cards are drawn once and kept in `data/storefront/cards/`; the URL carries a key, so a new title or cover is re-fetched by Discord and Facebook | Owner: share a post link in Discord to see it |
| 2026-11-30 | Claude | **Phase 6 added: video and voice** (owner). The voice-over maker is built on the Ollama server (Chatterbox TTS, guided set-up, 15–30 s sample; first 10 s matter most). Planned: click-to-play videos in articles, narrated walkthroughs rebuilt from script files, and an optional 30-minute recording for a fine-tuned voice | Owner: record the voice sample on a good day and try the test line. Claude: video block when the first video is posted |
| 2026-12-01 | Claude | **Phase 4 complete** (owner): Merchant Center set up by the owner 2026-11-30 (first fetch: 47 products, no file issues), the feed fetched daily; first Diagnostics check about 2026-12-08. Routine work (blog posts, listings, Merchant Center checks, pricing, month end) moved to a new "Ongoing" section, since it has no end date | Owner: check Merchant Center Diagnostics about Dec 8 and report disapprovals |
| 2026-12-04 | Claude | **Phase 5 started** (owner). Caught up on `storefront/binders` and the owner's binder chats. Recorded the done-when list and decisions: sign-up lists first, then paid pre-orders once the factory has quoted; no price shown until then; 4/9/12 pockets; limit 2; Fry Day and Jack-o'-Lantern first (samples approved), plus four Pokémon set binders and the KPDH and Lorcana colourways on sign-up lists; binders only. Supplier details in the git-ignored `docs/private/binder_suppliers.md`. Branch `storefront/phase5-binders`. **Stopped at:** decisions recorded, no code yet | Claude: rebuild the binders branch on main (migration number, pages per size, no-price wording, real design files). Owner: sample photos; the factory's bulk quote |
| 2026-12-04 | Claude | **Phase 5: binders rebuilt on main** (branch `storefront/phase5-binders`, not merged). The 2026-11-14 `/binders` work was ported, with its migration renumbered to `014_binder_waitlist`. New design format: six coloured parts drawn front, spine and open; pages per size; prices optional ("Price announced when pre-orders open"); a sample / in-design stage; spine code and word. Demos deleted. Nine real designs (ten with FATES, added the same day): Fry Day and Jack-o'-Lantern (samples approved), SV3.5 ORIGINAL, SV6.5 SHROUDED, SV8.5 PRISMATIC, and four KPDH colourways. Checked at 1366, 1920 and phone width. **Stopped at:** waiting on the owner | Owner: sample photos, the factory's bulk quote. Claude: photo support, then size variants and pre-order checkout |
| 2026-12-04 | Claude | **Phase 5: binder photos** (branch `storefront/binder-photos`). A design lists `photos:`; WebP files at 480 and 1200 px in `content/binders/photos/<slug>/`, made by `storefront/scripts/binder_photos.py`, served at `/binder-photos/`. The page shows them with the "reference design" caption, the grid uses the first; drawings stay for designs without. SV6.5 has the owner's five mock-ups. Spine word removed everywhere (code only, stacked); back branding debossed. **Stopped at:** not merged or deployed | Owner: which Fates; mock-ups for the other designs |
| 2026-12-04 | Claude | **Binder sizes: 9 and 12 pockets** (owner). The 4-pocket is gone from every design (no sign-ups yet); a page opens on the 9-pocket (`binders.DEFAULT_POCKETS`). Branch `storefront/binder-sizes` | Owner: mock-ups for the other set binders |
| 2026-12-04 | Claude | **SV4.5 colourway chosen** (owner): charcoal shell, silver edge and lettering, purple zipper, pull and lining; the owner's five mock-ups on its page. Black-and-gold and aqua-pink set aside. SV6.5 unchanged until the factory talks | Owner: mock-ups for SV3.5, SV8.5, ME2.5 shots |
| 2026-12-07 | Claude | **SV3.5 colourway chosen** (owner, from a side-by-side of two proposals): white shell, teal edge, zipper and lining, red pull, white pages, teal spine lettering. The teal tape and trim keep it clear of Vault X's white-and-red 151 edition. The owner's mock-ups are on its page (the open view is cropped from the colourway sheet, because the separate open shot came out with a red zipper) | Owner: mock-ups for SV8.5 |
| 2026-12-12 | Claude | **SV8.5 colourway chosen** (owner, from a side-by-side of "Prism Black" and "Super-Premium Mauve"): mauve-grey shell, iridescent rainbow edge (holographic silver if the factory can't make it), pink zipper, gold pull, sky-blue lining, black pages, silver spine lettering. The owner's five mock-ups are on its page | Owner: Fry Day / Jack-o'-Lantern sample photos; ME2.5 shots when ready |
| 2026-12-12 | Claude | **ME2.5 back to cream** (owner: the overall vote): cream shell, teal edge, yellow zipper, red pull, blue lining, black pages, gold lettering. The voted front view is its only picture for now (512 px, soft at full size); the blue colourway is set aside | Owner: a full six-shot set for ME2.5 |
| 2026-12-12 | Claude | **ME2.5 mock-ups on its page**: the owner's five shots replace the single voted view. The shots letter the spine in teal, so the design now says teal, not gold | Owner: Fry Day / Jack-o'-Lantern sample photos |
