/*
 * Shared by the two market apps: the desktop app (desktop_home.html) and the phone app
 * (mobile_app.html). Both load it before their own script:
 *
 *   <script src="/app-common.js?v=YYYYMMDD"></script>
 *
 * It holds what must read and work the same on both, so a change is made once:
 *   - LIST_DEFS: every list's name, menu group, data fields and wording (plain + desc).
 *     Each app builds its own LISTS from these with appLists(), adding its layout-only
 *     fields (columns, menu wiring) and choosing its menu order.
 *   - GUIDE_*: the "How it works" entries both apps show word for word.
 *   - storage keys, budget and index settings, and small formatting / pack-price helpers,
 *     including setLogoImg (the small set-logo copies).
 *
 * It's a plain script, not a module: its top-level names are visible to the app's own
 * script, so an app must not declare any of them again (the browser would refuse the page
 * script with "Identifier has already been declared"). Nothing here reads an app's state
 * or page elements; anything that does stays in the app.
 *
 * Bump the ?v= date in both pages after changing this file, so browsers fetch the new copy.
 * Created 2026-12-11 (code review: the two apps had drifted copies of these).
 */

// ---------- Lists ----------
// Shared fields: key, group (menu heading), label, plain (the "In plain words" box), desc
// (one-line summary), price / change / changeLabel (row fields), hotAt (flame threshold),
// and flags: buy, research, learn, track (+ tag), kindless (no singles/sealed switch),
// hidden (opened from a parent view, never from the menu), lorcana (shown in Lorcana mode
// only; Pokemon-only views are listed in each app). The order here is the desktop menu order.
const LIST_DEFS = [
  { key: "sealed_deals", group: "Buy", buy: true, kindless: true, label: "Sealed Deals", price: "latest_price", change: "vs_loose_pct", changeLabel: "vs loose packs", lowerIsBetter: true,
    desc: "Boxes, ETBs, tins and bundles compared with buying the same booster packs loose. Negative means the sealed product is the cheaper way to get those packs." },
  { key: "budget", group: "Buy", buy: true, kindless: true, label: "Budget Builder", price: "latest_price", change: "roc_30d_pct", changeLabel: "30 days",
    desc: "Don't know what to buy? Pick a budget and get a spread of the strongest actively traded hits that fit it." },
  { key: "graded_budget", group: "Buy", buy: true, kindless: true, label: "Graded Budget Builder", price: "latest_price", change: "roc_window_pct", changeLabel: "trend window",
    desc: "New and still being tuned: graded slabs whose PriceCharting prices are climbing, picked to fit a budget. Just for fun, not advice." },
  // Top Movers: a leaderboard to look at, not a buy list (owner, 2026-12-04; backtest in screener_routes.top_movers).
  { key: "top_movers", group: "Rising", label: "Top Movers", price: "p_now", change: "roc_pct", changeLabel: "30 days", hotAt: 60,
    plain: "The cards whose price shot up the most this month, like a leaderboard. Fun to watch, but the jump has mostly happened already, and the biggest ones often fall back.",
    desc: "This month's biggest % gains. Fun to watch, not a buy list: big jumps often fade. Flame = up 60%+." },
  // Confirmed Movers: the step after Early Movers (move_lists.compute_confirmed, reworked 2026-12-03).
  { key: "confirmed_uptrends", group: "Rising", label: "Confirmed Movers", price: "latest_price", change: "rise_30d_pct", changeLabel: "30 days",
    plain: "These were Early Movers a few weeks ago, and they kept climbing instead of slipping back. The race has started and they're still running. In past prices these did best when sold again within 1-2 months.",
    desc: "Former Early Movers that kept going: up 10-50% in 30 days, still near their high, 5-45 days after leaving their base. The move is under way: best for a 1-2 month hold. Steadiest first." },
  // Consistent Movers: clean 90-day trends (move_lists.compute, reworked 2026-12-04).
  { key: "sma30_holds", group: "Rising", label: "Consistent Movers", price: "latest_price", change: "roc_90d_pct", changeLabel: "90 days",
    plain: "These cards have gone up for three months like someone walking up a gentle staircase without tripping: slow, steady, no big falls. In past prices these did best when held for 3-6 months.",
    desc: "Clean 90-day trends: up 20-100% over 90 days, never more than 10% off their high, still rising, above their 30-day average for 30+ days. The long-hold list (3-6 months). Smoothest first." },
  // Starting to move: rules in scripts/common/move_lists.py (rewritten 2026-12-03).
  { key: "early_uptrends", group: "Starting to move", label: "Early Movers", price: "latest_price", change: "lift_pct", changeLabel: "above its base",
    plain: "This card's price sat still for a month, like a sleepy cat. Now it's waking up: a bit higher, step by step, and people are buying it. Spotting it here means you can look before most people notice. In past prices these did well held for a few months.",
    desc: "Flat for a month or more, now lifting off that base: 10-40% above it, rising in steps and trading often. Most traded first." },
  { key: "under_the_radar", group: "Starting to move", label: "Under the Radar", price: "latest_price", change: "rise_14d_pct", changeLabel: "14 days",
    plain: "Hardly anyone trades this card, and its price barely moved for three months. In the last two weeks it started creeping up. A quiet card waking up: one to keep an eye on before others see it.",
    desc: "Cards that don't trade much and sat nearly flat for 90 days (up 3-20%, no big jumps), now up 7%+ in the last two weeks. Biggest recent rise first." },
  { key: "breakouts", group: "Starting to move", label: "Breakouts", price: "latest_price", change: "jump_3d_pct", changeLabel: "3 days",
    plain: "Something is happening right now: the price jumped a lot in three days, higher than any time in the last three months. Like a crowd rushing into a shop. Check why before you buy: some jumps keep going, some fall back.",
    desc: "A sudden jump of 15%+ in 3 days to a new 90-day high, after a calm month, on a card that trades. Action right now: biggest jump first." },
  // Pullbacks: a warning list (owner, 2026-12-05): in a backtest most kept falling.
  { key: "good_buys", group: "Dipped", label: "Pullbacks", price: "latest_price", change: "roc_30d_pct", changeLabel: "30 days",
    plain: "These cards are sliding while cards like them aren't. It looks like a sale, but in past prices most kept falling, like a ball rolling downhill. Wait for it to stop before you buy, and keep an eye on any you own.",
    desc: "Falling faster than similar cards and their own set. A warning, not a bargain: in past prices most kept sliding. Handy for checking cards you own." },
  // Small Dips: reworked 2026-12-05 (owner; rules and backtest in screener_routes.small_dips).
  { key: "small_dips", group: "Dipped", label: "Small Dips", price: "latest_price", change: "roc_90d_pct", changeLabel: "90 days",
    plain: "These cards were climbing nicely and stopped for a breather, like a hiker resting on a bench halfway up. In past prices they did about as well as any card, with few big losses. For the stronger climbers, look at Consistent Movers.",
    desc: "Steady climbers taking a short pause: up 15-60% in 90 days, now 3-12% off their high. Smoothest climb first. About as good as the market in past prices; Consistent Movers did better." },
  { key: "set_dips", group: "Dipped", label: "Whole-set Dips", price: "latest_price", change: "roc_30d_pct", changeLabel: "30 days",
    plain: "When a whole set gets cheaper at once, like every toy in one aisle going on sale, it's usually the set cooling off (a reprint, fading hype), not one card. A picture of the market, not a buy list: in past prices these kept sliding. Cards are grouped by set, biggest group first.",
    desc: "Which sets are cooling off: cards 10%+ below their 90-day high, falling about as much as their whole set. A market picture, not a buy list: in past prices they kept sliding. Grouped by set." },
  { key: "sets", group: "Research", research: true, label: "Sets",
    desc: "Every set ranked by how broadly its cards are rising. Pick one to see its cards." },
  { key: "set", group: "Research", research: true, hidden: true, label: "Set", desc: "" },
  { key: "species", group: "Research", research: true, label: "Pokémon",
    desc: "Every printing of a Pokémon across all sets." },
  // Lorcana mode only (lorcana: true; added 2026-12-14, docs/lorcana_market_plan.md): Research
  // by Disney film and by ink, ranked like Sets, each row opening its cards. Data from
  // /lorcana/rankings and /lorcana/cards (lorcana_routes.py). Singles only, so kindless.
  { key: "films", group: "Research", research: true, lorcana: true, kindless: true, label: "Films",
    desc: "Every Disney film ranked by how broadly its cards are rising. Pick one to see its cards." },
  { key: "film", group: "Research", research: true, lorcana: true, kindless: true, hidden: true, label: "Film", desc: "" },
  { key: "inks", group: "Research", research: true, lorcana: true, kindless: true, label: "Inks",
    desc: "The six inks ranked by how broadly their cards are rising. A two-ink card counts under both of its inks and under Dual-ink." },
  { key: "ink", group: "Research", research: true, lorcana: true, kindless: true, hidden: true, label: "Ink", desc: "" },
  { key: "indexes", group: "Research", research: true, kindless: true, label: "Market Stats",
    desc: "Like a stock index, every index started at 1,000. Markets follow every product, each counting equally; Eras follow the most valuable cards of an era.",
    // Shown in Lorcana mode instead of desc (Lorcana's eras are release years).
    lorcanaDesc: "Like a stock index, every index started at 1,000. Markets follow every chase card or booster box, each counting equally; Years follow the most valuable cards of one year's sets." },
  { key: "set_values", group: "Research", research: true, kindless: true, hidden: true, label: "Market Stats",
    desc: "What it costs to buy every card in a set, and how much of that value sits in its top cards." },
  // Market Stats tabs added 2026-11-06 (render into the guide panel; see loadInsight).
  { key: "mood", group: "Research", research: true, kindless: true, hidden: true, label: "Market Stats",
    desc: "How broadly card prices are rising: one number from 0 to 100, from every single priced $2 or more." },
  { key: "track_record", group: "Research", research: true, kindless: true, hidden: true, label: "Market Stats",
    desc: "How each list's picks did 7, 14 and 30 days later, next to the whole market over the same days. Misses included." },
  { key: "releases", group: "Research", research: true, kindless: true, hidden: true, label: "Market Stats",
    desc: "New sets and how their cards are settling, plus what's coming next." },
  { key: "index", group: "Research", research: true, kindless: true, hidden: true, label: "Index", price: "marketPrice", desc: "" },
  { key: "track_all", group: "My lists", track: true, tag: "all", label: "All saved",
    desc: "Everything you've saved, with your price targets." },
  { key: "track_owned", group: "My lists", track: true, tag: "owned", label: "Buy List",
    desc: "Cards and sealed products you plan to pick up." },
  { key: "track_watchlist", group: "My lists", track: true, tag: "watchlist", label: "Watchlist",
    desc: "Items you're waiting on a price for." },
  { key: "track_favorite", group: "My lists", track: true, tag: "favorite", label: "Favorites",
    desc: "Cards you've starred." },
  { key: "track_research", group: "My lists", track: true, tag: "research", label: "Needs Review",
    desc: "Items you flagged to look into." },
  { key: "guide", group: "Learn", learn: true, kindless: true, label: "How it works",
    desc: "What each list and tool means, in plain language." },
];

// One app's LISTS: the shared definition of each key in `order` (default: LIST_DEFS order),
// with that app's own fields from `extras[key]` laid over it.
function appLists(order = LIST_DEFS.map((l) => l.key), extras = {}) {
  const byKey = new Map(LIST_DEFS.map((l) => [l.key, l]));
  return order.map((key) => {
    if (!byKey.has(key)) throw new Error(`app-common.js has no list "${key}"`);
    return { ...byKey.get(key), ...(extras[key] || {}) };
  });
}

// A small orange flame after the change when the list sets hotAt and the change reaches it (Top Movers).
function hotTag(row, list) {
  if (!list?.hotAt || !(row.change >= list.hotAt)) return null;
  const tag = el("span", { class: "hot-tag", title: `Up ${list.hotAt}%+: big jumps like this often fade`, role: "img", "aria-label": "Big jump, often fades" });
  tag.innerHTML = FLAME_SVG;  // a fixed icon, no data in it
  return tag;
}

// ---------- Lorcana "How it works" (Lorcana mode, admin-only; added 2026-12-14) ----------
// Both apps show this in place of the Pokemon guide while Lorcana is on screen, so it is
// written once here. `section(title, intro, items)` is the app's own section builder; tapWord
// is "Click" (desktop) or "Tap" (phone); phone adds the Deal Checker entry. The rarity groups
// follow scripts/common/lorcana_rarity.py and docs/lorcana_market_plan.md: change them together.
function lorcanaGuide(section, tapWord, phone = false) {
  return [
    section("Lorcana mode", "Disney Lorcana prices, for signed-in admins only while we try it out. The lists and checks work as they do for Pokémon; what's different is below."),
    section("Where the prices come from", "Every price is the TCGplayer market price for English Lorcana cards, collected once a night through TCGCSV, with history back to February 2024 (September 7 and 8, 2026 are missing). Card pictures come from Lorcast and are kept on our server; a card Lorcast doesn't have shows TCGplayer's picture."),
    el("section", {},
      el("h3", { text: "Thanks to TCGCSV" }),
      el("p", {}, "The nightly TCGplayer prices reach us through TCGCSV, a free service run by one person that much of the card-price community relies on. If this site helps you, you can support them by shopping on TCGplayer through ",
        el("a", { href: "https://cpt.tcgcsv.com/", target: "_blank", rel: "noopener sponsored", text: "cpt.tcgcsv.com ↗" }),
        ". They earn a small commission at no extra cost to you.")),
    section("Printings", "Each printing is tracked on its own: Normal, Cold Foil and, on some cards, Holofoil. The foil copy is often worth far more than the Normal one, so check which printing is in front of you."),
    section("Rarity groups", "A set's “Which cards” menu offers these groups first, then each rarity on its own.", [
      ["Chase", "Enchanted, Iconic and Epic: the cards collectors chase."],
      ["Legendary and Super Rare", "The next step down."],
      ["Rare and below", "Rare, Uncommon and Common."],
      ["Promos", "Promo cards, including a few TCGplayer lists without a rarity."],
      ["Illumineer's Quest", "Cards from the Illumineer's Quest sets, kept on their own."],
    ]),
    section("Research", "", [
      ["Sets", `Every set ranked by how broadly its cards are rising. ${tapWord} a set to see its cards, then narrow to a rarity group.`],
      ["Films", `Every Disney film ranked the same way, with its most valuable card. ${tapWord} a film to see all its cards.`],
      ["Inks", "The six inks ranked the same way. A two-ink card counts under both of its inks and under Dual-ink; cards without an ink (some promos and Illumineer's Quest cards) are under No ink."],
      ["Film and Ink menus", "Card lists have both, so you can see, say, only Frozen cards among the Top Movers."],
    ]),
    section("Market lists (Discover)", `Each list is a different way a card's price can be moving. ${tapWord} any card to see its chart and the checks below.`, GUIDE_MARKET_LISTS),
    section("Checks on every card", "", [
      ...(phone ? [["Is it a good buy?", "Type the seller's asking price and pick To keep or To resell for a verdict, as for Pokémon."]] : []),
      ["6-Month Hold", "Would buying today and selling in six months make money after fees? It adds TCGplayer's cut (about 13.25% + $0.30) and shipping, then looks at the trend and every past six-month stretch."],
      ["Targets", "Your own buy-below and sell-above prices. Saved cards show when they reach them."],
      ["Graded", "PSA, CGC, BGS and SGC prices from PriceCharting, downloaded once a day with their permission (Lorcana since December 26, 2026), each linking back to PriceCharting. PriceCharting's own ungraded price for cheap cards runs well above TCGplayer's, so the ungraded box shows TCGplayer's."],
      ["Stats", "The 30-day average, the low and high for the chart range, and printing details."],
    ]),
    section("Market Stats: indexes", "Like a stock index, each started at 1,000, so 2,000 means its cards doubled.", [
      ["Lorcana 100", "The 100 most valuable cards across every set and promo, added up, so the priciest cards carry the most weight."],
      ["Years (2023 to 2026)", "The same for the sets released in one year, starting on the release date of that year's first set."],
      ["Lorcana Chase", "Every Enchanted, Iconic and Epic card priced $2 or more, each counting equally: a $40 Epic moves it as much as a $1,300 Enchanted."],
      ["Lorcana Sealed", "Every set's booster box, each counting equally, so a new box joins without making the line jump."],
    ]),
    section("Pokémon only, for now", "Sealed Deals, the budget builders and the other Market Stats tabs (set values, market mood, track record, releases) aren't in Lorcana mode. Lorcana sealed deals are planned."),
    section("About these prices", "The market price is not a Near Mint price: it follows whichever condition sells most. Use it as one guide among several: check recent sold listings and the card itself before you buy or sell."),
    el("p", { class: "fine", text: "Disney Lorcana names, characters and card art belong to Disney and Ravensburger. Poke6s Market Watch is independent and not published, endorsed or approved by them. Market data for research only, not financial advice." }),
  ];
}

// ---------- "How it works" entries shared word for word ([term, text]) ----------
// The rest of each guide differs on purpose (Click vs Tap, phone-only Check and Feedback
// sections, shorter phone wording) and stays in each app's renderGuide().
const GUIDE_BUY = [
  ["Sealed Deals", "Boxes, ETBs, bundles and blisters compared with buying the same booster packs loose. A negative “vs loose packs” means the sealed product is the cheaper way to get those packs. Products whose packs can't all be priced show “—”. Collections often cost more than their packs: they also hold pins, figures, playmats or dice."],
  ["Budget Builder", "Pick a budget and get a spread of the strongest actively traded hits that fit it, at most two per set by default. Already own one? “I have this, swap it” finds a replacement. Like some of them? Keep those, and “New picks” fills the rest of the budget with cards you haven't seen yet. The picks change each day: cards picked on the last few days sit out for a while so others get a turn, and come back if they're still strong."],
  ["Graded Budget Builder", "The same idea for graded slabs: PSA 10s, 9s and 10s, or 8s to 10s, scored on each grade's own PriceCharting price (climbing, steady and selling) with every price linking to PriceCharting. Just for fun, not advice."],
];
const GUIDE_MARKET_LISTS = [
  ["Top Movers", "The biggest steady gains over the last 30 days, with real trading activity."],
  ["Confirmed Movers", "Cards that were Early Movers 5-45 days ago and kept going: up 10-50% in 30 days and still near their recent high. In the backtest these did best over 1-2 months."],
  ["Consistent Movers", "Clean, steady trends: up 20-100% over 90 days without dipping more than 10%, still rising. In the backtest these did best as 3-6 month holds."],
  ["Early Movers", "Cards that sat flat for a month or more and have started to climb: 10-40% above that flat price, in several steps, on a card that trades often."],
  ["Under the Radar", "Less popular cards, with few price changes, whose price sat nearly flat for 90 days and has just started to rise: up 7% or more in the last two weeks."],
  ["Breakouts", "Cards that were flat or rising slowly, then jumped 15% or more in 3 days to a new 90-day high. Something is happening right now."],
  ["Pullbacks", "Cards falling faster than similar cards and their own set (10%+ below their 90-day high for a week). A warning list, not bargains: in past prices most kept sliding, and fewer than half were up 15% six months later."],
  ["Small Dips", "Steady climbers taking a short breather: up 15-60% over 90 days and up over the year, now 3-12% below their recent high, back near their 30-day average and down this week. Smoothest climb first. In past prices they did about as well as the market with few big losses; Consistent Movers did better."],
  ["Whole-set Dips", "Cards falling about as much as their whole set: the set is cooling off (a reprint, fading hype), not the card. A picture of which sets are sliding, grouped by set. Not a buy list: in past prices these kept falling."],
];

// ---------- Saved lists and price targets ----------
// One browser storage and account sync for both apps, so a card saved on one shows up on the other.
const SAVE_TAGS = [["favorite", "Favorite"], ["watchlist", "Watchlist"], ["research", "Needs Review"], ["owned", "Buy List"]];
const TOKEN_KEY = "pokemon-momentum-tracking-token";
const LOCAL_TAGS_KEY = "pokemon-momentum-tags";
const TARGETS_KEY = "pokemon-momentum-price-targets";
const TCGPLAYER_AFFILIATE_BASE = "https://partner.tcgplayer.com/jR1OJb";

// ---------- Budget Builder and Graded Budget Builder ----------
// Budget Builder and Graded Budget Builder share one set of controls, Keep and New picks.
const BUDGET_LISTS = ["budget", "graded_budget"];
const isBudgetList = (key) => BUDGET_LISTS.includes(key);
const BUDGET_PRESETS = { budget: [75, 150, 250, 400], graded_budget: [100, 250, 500, 750, 1000] };
const BUDGET_DEFAULT = { budget: 150, graded_budget: 250 };
const GRADE_CHOICES = ["10", "9-10", "8-10"];
// Keep / seen / swap keys: graded picks carry the grade too ("productId||subType||grade").
const pickKey = (row) => row.raw?.key || row.key;
const BUDGET_ALL_RARITIES = ["illustration_rare", "special_illustration_rare", "ultra_rare", "hyper_rare", "secret_rare", "double_rare", "holo_rare", "promo"];
const PICK_REASONS = {
  "near 30d trend": "Near its 30-day average", "active movement": "Trades often", "under the radar": "Under the radar",
  "early uptrend": "Early mover", "good buy setup": "Pullback entry", "popular pokemon": "Popular Pokémon",
  "steady climb": "Steady climb", "sells often": "Sells often", "near average": "Near its recent average",
  "picked recently": "Picked recently, still strong",
};

// ---------- Research: set filters, Pokémon suggestions and the Market Stats indexes ----------
// A set's "Which cards" menu: the rarity filters /group_products understands.
const SET_FILTER_LABELS = {
  all: "All cards", hits: "Hits only", ir_plus: "Illustration Rare and up", bulk: "Bulk", common: "Common", uncommon: "Uncommon",
  rare: "Rare", holo_rare: "Holo Rare", double_rare: "Double Rare", illustration_rare: "Illustration Rare",
  special_illustration_rare: "Special Illustration Rare", ultra_rare: "Ultra Rare", hyper_rare: "Hyper Rare", secret_rare: "Secret Rare",
  promo: "Promo", stamped: "Stamped", reverse_holo: "Reverse Holo", pokeball_holo: "Poke Ball Holo", masterball_holo: "Master Ball Holo",
  ball_pattern: "Ball Pattern", energy_symbol_pattern: "Energy Symbol Pattern",
};
const SPECIES_SUGGESTIONS = ["Charizard", "Pikachu", "Umbreon", "Gengar", "Mew", "Rayquaza", "Lugia", "Eevee"];
// The Top 151 indexes (and Lorcana 100) span every era, so they're listed first in Market
// Stats → Eras. (Until 2026-12-03 they were tagged "Overall market"; the Markets group's Whole
// Market is that now.)
const ALL_ERA_INDEXES = new Set(["pokemon100", "jp_pokemon100", "lorcana100"]);
// Era indexes per market (index_config), newest era first. Lorcana (LOR, admin-only) has no
// eras: one index per release year, listed under "Years".
const INDEXES = {
  EN: ["mega100", "sv100", "swsh100", "sm100", "xy100", "bw100", "dp100", "ex100", "ecard100", "neo100", "wotc100", "pokemon100"],
  JP: ["jp_sv100", "jp_pokemon100"],
  LOR: ["lorcana_2026", "lorcana_2025", "lorcana_2024", "lorcana_2023", "lorcana100"],
};
// Market indexes (index_config.MARKET_INDEX_DEFINITIONS): every product priced $2+, equal-
// weighted. Market Stats → Indexes lists them in their own "Markets" group, above the eras.
const MARKET_INDEXES = {
  EN: ["market_all", "market_singles", "market_sealed"],
  JP: ["jp_market_all", "jp_market_singles", "jp_market_sealed"],
  // Lorcana: every chase card (Enchanted, Iconic, Epic) and every set's booster box.
  LOR: ["lorcana_chase", "lorcana_sealed"],
};
// Graded market indexes (PriceCharting graded prices, equal-weighted): admin-only until the
// owner publishes them. The server answers 404 to anyone else; each app lists them only once
// its owner check has confirmed an admin.
const GRADED_INDEXES = {
  EN: ["graded_psa10", "graded_9"],
  JP: ["jp_graded_psa10", "jp_graded_9"],
};

// ---------- Formatting and page-building helpers ----------
const keyOf = (productId, subTypeName) => `${productId}||${subTypeName || ""}`;
const money = (value) => (Number.isFinite(value) && value > 0
  ? `$${value.toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 })}` : "—");
const pct = (value) => (Number.isFinite(value) ? `${value >= 0 ? "+" : ""}${value.toFixed(1)}%` : "—");
const sharePct = (v) => (Number.isFinite(v) ? `${Math.round(v)}%` : "—");
const level = (v) => (Number.isFinite(v) ? Math.round(v).toLocaleString() : "—");
const fmtDate = (iso) => new Date(`${iso}T00:00:00Z`).toLocaleDateString(undefined, { month: "short", day: "numeric", year: "numeric", timeZone: "UTC" });
const el = (tag, attrs = {}, ...children) => {
  const node = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) {
    if (v === undefined || v === null || v === false) continue;
    if (k === "class") node.className = v;
    else if (k === "text") node.textContent = v;
    else node.setAttribute(k, v === true ? "" : v);
  }
  node.append(...children.filter((c) => c !== null && c !== undefined));
  return node;
};
// A set logo: the small copy (images/logos/small/<groupId>.webp, a few KB, made by
// scripts/utilities/sync_set_logos.py), not the full-size original, which can be over 1 MB.
// If the small copy is missing, it falls back once to the original PNG.
function setLogoImg(groupId, cls) {
  const img = el("img", { class: cls, src: `/images/logos/small/${groupId}.webp`, alt: "", loading: "lazy" });
  img.addEventListener("error", () => { img.src = `/images/logos/${groupId}.png`; }, { once: true });
  return img;
}
// Most endpoints answer {columns, rows}; turn that into one object per row.
function rowObjects(payload) {
  const cols = payload.columns || [];
  return (payload.rows || []).map((row) => Object.fromEntries(cols.map((c, i) => [c, row[i]])));
}
// Release-date sorting for set lists. Dates come from the server (set_release_dates in
// query_support.py); a set without one sorts last either way.
const releaseTime = (r) => (r.release_date ? Date.parse(r.release_date) : NaN);
// "Released Mar 2006" for the row's detail line; approximate dates show the year only.
function releaseLabel(r) {
  if (!r.release_date) return "";
  if (r.release_precision === "approximate") return `released ~${r.release_date.slice(0, 4)}`;
  const d = new Date(`${r.release_date}T12:00:00Z`);
  return `released ${d.toLocaleDateString(undefined, r.release_precision === "month" ? { month: "short", year: "numeric" } : { month: "short", day: "numeric", year: "numeric" })}`;
}
const FLAME_SVG = '<svg viewBox="0 0 24 24" width="17" height="17" style="display:block" aria-hidden="true"><path fill="currentColor" d="M12.5 2c.9 3.4-1.4 5.2-2.9 7.4C8.4 11.2 7 13 7 15.3a5 5 0 0 0 10 0c0-2.1-1-3.7-2.1-4.8.1 1.7-.6 2.8-1.6 3.2.5-3.8-.4-7.9-.8-11.7z"/></svg>';

// ---------- Sealed Deals: what the packs inside would cost bought loose ----------
// Loose booster-pack price per set name. Only plain "<Set> Booster Pack" listings count: mini, promo,
// pin-bundle and vintage edition packs would make the comparison misleading.
const SAME_SET_PACK_TYPES = new Set(["Booster Box", "Booster Box Case", "Half Booster Box", "Booster Bundle", "Booster Bundle Case", "Elite Trainer Box", "Elite Trainer Box Case", "Pokemon Center ETB", "Pokemon Center ETB Case", "Pack Blister", "Pack Blister Case", "Sleeved Pack", "Sleeved Booster Case", "Booster Bundle Display", "Build & Battle Box", "Build & Battle Display"]);
const setAliases = (groupName) => {
  const name = String(groupName || "");
  const short = name.replace(/^[^:]+:\s*/, "").replace(/^(SM|XY|SWSH|BW|DP|HGSS|EX)\s+-\s+/, "");
  return [...new Set([name, short])];
};
function loosePackPrices(items) {
  const prices = new Map();
  for (const item of items) {
    const name = String(item.productName || "");
    if (item.productType !== "Booster Pack" || item.pack_count !== 1 || !(item.latest_price > 0)) continue;
    if (/\[|mini|special|promo|packs|general mills|miscellaneous/i.test(`${name} ${item.groupName}`) || !/Booster Pack$/.test(name)) continue;
    for (const alias of setAliases(item.groupName)) {
      if (!prices.has(alias) || prices.get(alias).price > item.latest_price) prices.set(alias, { price: item.latest_price, name });
    }
  }
  return prices;
}
function packBreakdown(item, prices) {
  if (item.productType === "Booster Pack" || !item.pack_mix) return { vs_loose_pct: null };
  // Collection boxes and tins often hold packs from other sets; unless their mix was listed by hand
  // (pack_mix_listed: the owner's checklist or a hand entry in api.py), the guess from the product's
  // own set isn't reliable enough.
  const handListed = Boolean(item.pack_mix_listed) || String(item.pack_mix).includes(",");
  if (!handListed && !SAME_SET_PACK_TYPES.has(item.productType)) return { vs_loose_pct: null };
  const parts = String(item.pack_mix).split(",").map((part) => /^(\d+)x (.+)$/.exec(part.trim()));
  if (parts.some((m) => !m || !prices.has(m[2].trim()))) return { vs_loose_pct: null };
  const lines = parts.map((m) => ({ count: Number(m[1]), set: m[2].trim(), price: prices.get(m[2].trim()).price }));
  const loose = lines.reduce((sum, line) => sum + line.count * line.price, 0);
  if (!(loose > 0) || !(item.latest_price > 0)) return { vs_loose_pct: null };
  return { loose_value: loose, loose_lines: lines, vs_loose_pct: (item.latest_price / loose - 1) * 100 };
}
