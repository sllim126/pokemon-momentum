/*
 * Shared Poke6s site shell: one header and one navigation for every page, organized
 * around the five task areas. Pages opt in with:
 *
 *   <script src="/site-shell.js" defer></script>
 *
 * Pages that already have their own logo and account menu (the dashboards) use
 * data-shell="nav" on that tag to get only the area navigation row.
 *
 * The header is inserted at the top of <body>, or replaces <div id="site-shell"> when a
 * page provides one (it is not placed inside it, so select the header as `.ps-shell`).
 * The highlighted area comes from <body data-area="..."> when set, otherwise from the
 * page address (PATH_AREAS). The area links (/buy, /discover, ...) are forwarded by the
 * server to the matching app view; their own landing pages were deleted on 2026-12-12.
 *
 * Above the header sits the Poke6s family bar (Shop / Market), the same strip poke6s.com and the
 * store admin show, so the sites read as one (step 9a, 2026-11-20); the matching footer strip
 * (.ps-foot, 2026-11-25) closes every page. The phone app (mobile_app.html) has its own copy of
 * both because it doesn't load this script.
 *
 * The links point at the older page addresses on purpose: the server forwards each one,
 * on computers and phones alike, to the matching app view (desktop_app_redirect in api.py).
 */
(function () {
  // The five task areas in the header. Each link is forwarded by the server to its app view.
  const AREAS = [
    { key: "buy", label: "Buy" },
    { key: "discover", label: "Discover" },
    { key: "research", label: "Research" },
    { key: "track", label: "Track" },
    { key: "learn", label: "Learn" },
  ];

  const SCRIPT_MODE = (document.currentScript && document.currentScript.dataset.shell) || "full";

  // Dashboard tabs and mobile modes map onto areas so the nav highlights the right one.
  const RESEARCH_TABS = new Set(["group_products", "browse_species", "group_signals", "time_to_buy"]);

  function dashboardArea() {
    const params = new URLSearchParams(window.location.search);
    if (params.get("mode") === "tracked" || params.get("tab") === "tracked_items") return "track";
    if (RESEARCH_TABS.has(params.get("tab") || "")) return "research";
    return "discover";
  }

  // Which area a page belongs to, for highlighting the nav.
  const PATH_AREAS = [
    [/^\/(buy|sealed-deals|budget-builder)\b/, "buy"],
    [/^\/discover\b/, "discover"],
    [/^\/(research|set-explorer|index-overview)/, "research"],
    [/^\/(track|account-settings)\b/, "track"],
    [/^\/learn\b/, "learn"],
  ];

  // The shop's address. Hard-coded: the market site has no setting for it, and it never changes.
  const SHOP_URL = "https://poke6s.com/";

  const CSS = `
    .ps-family { display: flex; align-items: center; gap: 2px; padding: 3px 16px; flex: none; position: relative; z-index: 1001;
      background: var(--shell-bg, #050b14); border-bottom: 1px solid rgba(var(--line-rgb, 136, 162, 205), 0.16);
      font: 600 12.5px/1.4 Inter, system-ui, -apple-system, "Segoe UI", sans-serif; }
    .ps-family a { color: #93a6c8; text-decoration: none; padding: 3px 10px; border-radius: 999px; }
    .ps-family a:hover { color: #eaf1ff; }
    .ps-family a[aria-current="page"] { color: #eaf1ff; background: rgba(var(--accent-rgb, 77, 163, 255), 0.16); }
    .ps-foot { display: flex; flex-wrap: wrap; align-items: center; gap: 2px; padding: 3px 16px; flex: none;
      background: var(--shell-bg, #050b14); border-top: 1px solid rgba(var(--line-rgb, 136, 162, 205), 0.16); color: #93a6c8;
      font: 600 12.5px/1.4 Inter, system-ui, -apple-system, "Segoe UI", sans-serif; }
    .ps-foot a { color: #93a6c8; text-decoration: none; padding: 3px 10px; border-radius: 999px; }
    .ps-foot a:hover { color: #eaf1ff; }
    .ps-foot span { margin-left: auto; padding: 3px 10px; font-weight: 500; }
    .ps-shell { position: relative; z-index: 1000; font-family: Inter, system-ui, -apple-system, "Segoe UI", sans-serif;
      background: rgba(var(--header-rgb, 8, 17, 29), 0.94); backdrop-filter: blur(8px); border-bottom: 1px solid rgba(var(--line-rgb, 136, 162, 205), 0.2); }
    .ps-shell-inner { max-width: 1440px; margin: 0 auto; padding: 8px 16px; display: flex; align-items: center; gap: 16px; }
    .ps-brand { display: flex; align-items: center; gap: 8px; color: #eaf1ff; text-decoration: none; font-weight: 700; letter-spacing: 0.02em; }
    .ps-brand img { height: 28px; width: auto; display: block; }
    .ps-shell, .ps-shell-inner { max-width: 100%; min-width: 0; box-sizing: border-box; }
    .ps-nav { display: flex; gap: 4px; flex: 1; min-width: 0; overflow-x: auto; scrollbar-width: none; }
    .ps-nav::-webkit-scrollbar { display: none; }
    .ps-nav a, .ps-side a { color: var(--nav-text, #b8c7e3); text-decoration: none; font-size: 14px; font-weight: 600; padding: 8px 12px; border-radius: 8px; white-space: nowrap; }
    .ps-nav a:hover, .ps-side a:hover { color: #fff; background: rgba(var(--line-rgb, 136, 162, 205), 0.14); }
    .ps-nav a[aria-current="page"] { color: #fff; background: rgba(var(--accent-rgb, 77, 163, 255), 0.22); box-shadow: inset 0 0 0 1px rgba(var(--accent-rgb, 77, 163, 255), 0.5); }
    .ps-side { display: flex; gap: 4px; margin-left: auto; }
    .ps-side a.ps-admin { color: #ffcf7a; }
    .ps-side a.ps-admin[hidden] { display: none; }
    .ps-shell.ps-nav-only .ps-shell-inner { padding: 6px 16px; }
    .ps-shell.ps-nav-only .ps-nav a { font-size: 13px; padding: 6px 12px; }
    @media (max-width: 640px) {
      .ps-shell-inner { flex-wrap: wrap; gap: 4px 8px; padding: 8px 12px; }
      .ps-brand span { display: none; }
      .ps-nav { order: 3; flex-basis: 100%; }
      .ps-nav a, .ps-side a { padding: 8px 10px; font-size: 13px; }
      .ps-shell.ps-nav-only .ps-shell-inner { padding: 6px 6px; }
      .ps-shell.ps-nav-only .ps-nav { gap: 2px; justify-content: space-between; }
      .ps-shell.ps-nav-only .ps-nav a { padding: 6px 8px; }
    }
  `;

  // Area to highlight: the page's data-area if it sets one, otherwise worked out from the URL.
  function currentArea() {
    const forced = document.body && document.body.dataset.area;
    if (forced) return forced;
    const path = window.location.pathname;
    if (/^\/(dashboard|mobile)?$/.test(path) || path === "/dashboard-dev") return dashboardArea();
    const match = PATH_AREAS.find(([pattern]) => pattern.test(path));
    return match ? match[1] : "";
  }

  // The sign-in token cookie (pm_tracking_token) set by the dashboards and Account page.
  function trackingToken() {
    const match = document.cookie.match(/(?:^|;\s*)pm_tracking_token=([^;]+)/);
    return match ? decodeURIComponent(match[1]) : "";
  }

  // Show the Admin link only when the signed-in user is an admin (the server decides).
  async function revealAdminLink(link) {
    const token = trackingToken();
    if (!token) return;
    try {
      const res = await fetch("/tracking/session", { headers: { Authorization: `Bearer ${token}` } });
      if (!res.ok) return;
      const payload = await res.json();
      if (payload && payload.user && payload.user.is_admin) link.hidden = false;
    } catch (_err) {
      // Signed-out or offline: the admin link simply stays hidden.
    }
  }

  function buildHeader() {
    const area = currentArea();
    const header = document.createElement("header");
    header.className = "ps-shell";
    const navLinks = AREAS.map((a) => `<a href="/${a.key}"${a.key === area ? ' aria-current="page"' : ""}>${a.label}</a>`).join("");
    if (SCRIPT_MODE === "nav") {
      header.classList.add("ps-nav-only");
      header.innerHTML = `<div class="ps-shell-inner"><nav class="ps-nav" aria-label="Main">${navLinks}</nav></div>`;
      return header;
    }
    header.innerHTML = `
      <div class="ps-shell-inner">
        <a class="ps-brand" href="/" aria-label="Poke6s home">
          <img src="/images/Favidon.png" alt="" /><span>Poke6s Market Watch</span>
        </a>
        <nav class="ps-nav" aria-label="Main">${navLinks}</nav>
        <div class="ps-side">
          <a class="ps-admin" href="/admin" hidden>Admin</a>
          <a href="/account-settings">Account</a>
        </div>
      </div>`;
    revealAdminLink(header.querySelector(".ps-admin"));
    return header;
  }

  // The Poke6s family bar: the same Shop / Market strip as poke6s.com and the store admin.
  function buildFamilyBar() {
    const bar = document.createElement("nav");
    bar.className = "ps-family";
    bar.setAttribute("aria-label", "Poke6s sites");
    bar.innerHTML = `<a href="${SHOP_URL}">Shop</a><a href="/" aria-current="page">Market</a>`;
    return bar;
  }

  // The Poke6s family footer: the same strip closes poke6s.com, the market and the store admin
  // (step 9a, 2026-11-25). Store copy: storefront/app/templates/base.html; keep the links in step,
  // except Terms: the market links its own terms (poke6s.com/market-terms), the store its shop terms.
  // It is appended last in <body>; the desktop app's flex column gives it its ~25 px.
  function buildFamilyFooter() {
    const foot = document.createElement("nav");
    foot.className = "ps-foot";
    foot.setAttribute("aria-label", "Poke6s");
    const year = new Date().getFullYear();
    foot.innerHTML = `<a href="${SHOP_URL}">Shop</a><a href="/">Market</a><a href="${SHOP_URL}articles">Articles</a>`
      + `<a href="${SHOP_URL}contact">Contact</a><a href="${SHOP_URL}privacy">Privacy</a>`
      + `<a href="${SHOP_URL}market-terms">Terms</a><span>© ${year} Poke6s LLC</span>`;
    return foot;
  }

  function mount() {
    if (document.querySelector(".ps-shell")) return;
    const style = document.createElement("style");
    style.textContent = CSS;
    document.head.appendChild(style);
    const slot = document.getElementById("site-shell");
    const header = buildHeader();
    if (slot) slot.replaceWith(header);
    else document.body.insertBefore(header, document.body.firstChild);
    // Pages with their own logo (data-shell="nav") get the bar too, at the very top.
    if (!document.querySelector(".ps-family")) document.body.insertBefore(buildFamilyBar(), document.body.firstChild);
    if (!document.querySelector(".ps-foot")) document.body.appendChild(buildFamilyFooter());
  }

  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", mount);
  else mount();
})();
