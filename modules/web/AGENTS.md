# web

- **Purpose:** the Duct workspace UI (ADR 0012): login, catalog browser, SQL editor with
  results, dashboards (ADR 0008). Mounted by `duct serve` like any other protocol.
- **Contract:** `core/contract/v1` `Protocol`; registers as `protocol/web`. Imports only
  `core/contract`, `core/registry` and `core/dashboards` (pure: YAML parsing and the translation of
  filters to semantic requests; no I/O besides reading the files). All data goes through `QueryHandler.Query` with the
  session `Identity`; credentials go only through `AuthProvider.Authenticate`
  (`Scheme: "password"`). No data or credentials are ever stored in the browser.
- **Config:** `notebooks_listen`, `notebooks_url` (above), `listen` (alias `addr`; default `127.0.0.1:8484`, port 0 = random; bound in Init, reported by `Addr()` as `contract.Addresser`), `secure_cookies` (bool; default: Secure
  flag when HTTPS or `X-Forwarded-Proto: https`), `session_ttl` (absolute timeout, default `12h`), `session_idle_timeout` (default `2h`),
  `session_key` / env `DUCT_WEB_SESSION_KEY` (base64 32 bytes), `session_key_file` (generated once, 0600;
  `duct serve` passes `.duct/web_session.key`), `session_key_previous` / env `DUCT_WEB_SESSION_KEY_PREVIOUS`
  (rotation), `trust_proxy` (right-most `X-Forwarded-For`), `login_max_attempts` (5), `login_ip_max_attempts` (20),
  `login_lockout` (15m, doubles on repeats, max 24h),
  `row_limit` (default 1000), `query_timeout` (default `60s`),
  `dashboards_dir` (folder with `dashboards/*.yaml`; `duct serve` passes `<project>/dashboards`; unset: none).
- **Routes:** `/login` (GET/POST), `/logout` (POST), `/catalog`, `/catalog/{schema}/{table}`,
  `/sql`, `GET /catalog.json` (role-visible schemas/tables/columns for drag & drop and autocompletion), `POST /sql/run` (Datastar SSE), `/dashboards`, `/dashboards/{name}`,
  `POST /dashboards/{name}/data` (SSE), `/jobs...`, `/notebooks...` and `/nb/...` (below), `/admin...` (below), `/static/*`.
- **Shell:** server-rendered frame (templ) with a collapsible sidebar (Catalog, SQL editor,
  Dashboards, Notebooks, Trabajos, Admin — Admin only for role `duct_admin`), breadcrumbs, a user
  menu and a light/dark/system toggle. The `static/shell.js` island (a classic script loaded in
  `<head>` so the theme applies before first paint) persists the theme and sidebar in
  `localStorage`, filters the schema trees client-side, drives the tabs and the editor/results
  splitter, and keeps worksheets and the query history in `localStorage` (nothing leaves the
  browser). Tabs are keyboard-navigable (`role="tab"` + arrows); contrast is AA.
- **Catalog:** `/catalog` shows a searchable schema → table → columns tree plus an overview;
  `/catalog/{schema}/{table}` adds tabs Columnas (name, type, nullable), Vista previa (first 100
  rows) and Detalles. Nullability comes from `is_nullable` (the governed `Catalog` stream carries
  it); the row count runs `SELECT count(*)` through `QueryHandler` as the session identity and the
  last snapshot through the OPTIONAL `contract.SemanticQuerier.LakeSnapshot`; whatever governance
  denies shows as "—". "Abrir en editor SQL" deep-links to `/sql?q=…`.
- **SQL editor:** DBeaver-style schema browser on the left (click inserts at the cursor, double-click previews 100 rows, right-click menu, arrows/Enter, Ctrl/Cmd+click multi-selects columns, width and collapse persisted). Rows are HTML5-draggable with a custom payload (`application/json`); the editor's `domEventHandlers` resolve the drop with `posAtCoords`, draw a drop caret and return true so CodeMirror never inserts the raw text. Table on an empty editor/line -> `SELECT cols FROM s.t LIMIT 100`; Alt or inside a statement -> `s.t`. Autocompletion comes from `/catalog.json` through `lang-sql` (schema., table./alias. prefixes, keywords). CodeMirror on
  top, results below with a draggable splitter. `Ctrl/Cmd+Enter` (or Ejecutar) runs the selection
  if there is one, else the whole worksheet: the island keeps the selection in signal `sel` and
  the server prefers it over `sql`. Results have sticky headers, type badges, per-cell/per-row
  copy, CSV export and an error panel with `Lx:Cy` when the engine reports a position. Worksheets
  and history are client-side only.
- **Dashboards:** the YAML is re-read on every request (edit and reload). Optional top-level `grants`
  restricts visibility to the listed roles (empty/omitted allows every authenticated role; `duct_admin`
  always has access); hidden from `/dashboards` and `/catalog`, 403 on `GET /dashboards/{name}` and
  `POST .../data` before any query runs. Charts never run SQL: they call the
  OPTIONAL `contract.SemanticQuerier` of the QueryHandler (`SemanticQuery` as the session identity,
  `LakeSnapshot`); without it (or without a model) every chart shows an error panel. `POST .../data` gets
  the Datastar signals (`f_<filter>`, `cross`, `ev`), rebuilds the state from the YAML (the browser never
  names a field), and streams one `<duct-chart>` patch per chart. Cache (`lru.go`): key = sha256(latest
  DuckLake snapshot, role, request), 256 entries / 32 MB, errors never cached, no snapshot = no cache.
  Cross-filter: the island emits `ductcross` (click: the value; brush: a range of categories), Datastar
  sets signal `ev`, the server toggles it into signal `cross` (source chart -> values of its first dim)
  and applies it to every chart but the source (`cross_filter: false` opts a chart out). Cache hits skip the
  audit log (the first query of each snapshot is audited).
- **Jobs (`jobs.go`, `jobs.templ`, `consoleutil.go`):** `/jobs`, `/jobs/{name}`, `/jobs/{name}/runs/{id}`
  and `.../live` (Datastar SSE that patches `#run-live` until the run ends). Data and actions come from the
  OPTIONAL `contract.JobsConsole` of the QueryHandler. Everyone reads; `POST /jobs/{name}/run`,
  `/jobs/{name}/enabled` and `.../runs/{id}/cancel` are duct_admin only (403 before calling the core, which
  checks and audits again). The DAG is a server-rendered SVG layered graph (`layoutDAG`): no xyflow, no JS;
  nodes link to the task row (`#task-<id>`). Cron wording is `humanSchedule` (anything unknown shows
  as "Cron: ..."). Run ids are shown shortened (`runLabel`); the full id is the URL.
- **Notebooks (`notebooks.go`, `notebooks.templ`; ADR 0006):** `/notebooks` (list, create form for editor roles),
  `/notebooks/{name}` (marimo embedded in an `<iframe>` + comments side panel; `?mode=run|edit`), `.../history` (+ diff via
  `?to=`/`?from=`), POSTs `.../rename|delete|restore`, Datastar POSTs `.../comments` and `.../comments/{id}/resolve|reopen`.
  Everything comes through the OPTIONAL `contract.NotebooksConsole` (`core/notebooks` does the authorization — editor roles,
  admin-only delete, the per-file lock — and `core/governance` audits). The marimo process is NOT served from the console's
  origin: `nbauth.go` runs a second listener (`notebooks_listen`, default console port+1, `off` disables; `notebooks_url` = its
  public origin behind a proxy, or a wildcard template like `https://{name}.nb.example.com` for one subdomain per notebook via
  `nbHostLabel`) with only `GET /nb-auth` and `/nb/{mode}/{name}/...`. When `notebooks_url` is unset and `notebooks_listen` is left
  at its loopback default, `nbPool` allocates a dedicated loopback port per notebook so each notebook has its own origin (the base
  listener answers 404); the expected `Host` is sealed into the ticket and cookie. The page mints a
  single-use 30 s ticket (sealed with the session key, purpose `ticket`) that the iframe redeems for a `duct_nb` cookie (HttpOnly,
  Strict, path = the notebook, purpose `cookie`, idle-limited, ends with the console session and its logout). The proxy
  (`httputil.ReverseProxy`, http AND websocket) takes only that cookie (never `duct_session`), refuses cross-site
  `Sec-Fetch-Site`/`Origin` (upgrades too; the console's iframe navigation is the one same-site exception), 403 before the upgrade
  without it, strips `Cookie`/`Authorization`/`Referer`, injects marimo's password and drops its `Set-Cookie`/CSP/CORS. Its CSP
  (`nbCSP`) allows framing only from the console's origin (carried by the ticket); the notebook page of the console adds `frame-src`
  for the notebook origin, the rest keeps the strict CSP, and the console refuses cross-origin script reads (`sameOrigin`).
  `Web.Handlers` returns both handlers; `NotebooksAddr()` is the second address. Logout stops the user's processes.
- **Admin (`admin.go`, `admin.templ`):** `/admin` (status), `/admin/users`, `/admin/roles[/{role}]`
  (grants, row filters, masks, quota), `/admin/tokens`, `/admin/audit` (filters + pagination). 403 page for
  non-admins on every verb. Reads and changes go through the OPTIONAL `contract.AdminCaller` (the same code
  as `/admin/v1`: governance validation errors reach the form unchanged, nothing is re-implemented);
  the audit viewer uses `contract.AuditReader`. Forms are plain POSTs with CSRF and post/redirect/get:
  the outcome, the draft of a failed form and any secret (temporary password, new token) travel in
  an in-memory one-shot `flash` (`flash.go`, bound to the session, deleted when read, 2 min TTL), never in a
  URL, cookie or the token list; reloading shows nothing.
- **Security:** session cookie `HttpOnly`+`SameSite=Strict`; sessions are stateless: the cookie is
  XChaCha20-Poly1305 (identity, id, CSRF secret, timestamps, key id) so they survive restarts; logout
  uses an in-memory denylist (a restart forgets it; stolen cookies live until idle/absolute timeout);
  idle timeout slides by re-sealing the cookie; failed logins are limited per user and per IP (429 +
  `Retry-After`, generic message, minimum latency); POSTs need a CSRF token (login: double-submit cookie; the rest: HMAC of the
  session id, in form field `csrf` or header `X-CSRF-Token`) plus same-origin checks
  (`Origin`, `Sec-Fetch-Site`); strict CSP (`'unsafe-eval'` only because Datastar needs it).
  Output is escaped by templ.
- **Stack and build (no Node):**
  - templ `v0.3.1070` (`ui.templ` -> `ui_templ.go`, committed) and Tailwind standalone
    `4.3.3` (`ui/input.css` -> `static/app.css`, committed). Both run in `go generate`
    (`just generate`); `just check` fails if the committed output is stale. Pinned in
    `mise.toml`. Plain templ components, no templUI (see note in `ui.templ`).
  - Datastar client `v1.0.4`, vendored as `static/datastar.js`
    (sha256 `727844adfc825ee651fb93c544a2a739986f9a21820a94524b35f0cac470cf91`, from
    `raw.githubusercontent.com/starfederation/datastar/v1.0.4/bundles/datastar.js`).
    Go SDK `datastar-go v1.2.2`. Bumping: replace both, update this hash.
  - CodeMirror 6 island: `static/editor.js` is built by `just bundle` (`tools/bundle`,
    esbuild as a Go library) from `tools/bundle/web/editor.js`; the npm tarballs are pinned
    with sha512 integrity in `tools/bundle/web/package-lock.json`. The output is committed.
    The shell island (`static/shell.js`, from `tools/bundle/web/shell.js`, no npm deps) is
    built the same way and is tiny; each page loads only the islands it needs (editor on
    `/sql`, charts on dashboards, shell everywhere).
  - ECharts island: `static/charts.js` (`<duct-chart>` custom element in a shadow root; ECharts 6.1.0 +
    zrender 6.1.0 + tslib 2.3.0 tree-shaken: line, bar, pie, scatter, heatmap, grid, tooltip, legend,
    visualMap, brush, canvas renderer) built by the same `just bundle` from `tools/bundle/web/charts.js`;
    KPI and table need no ECharts. Light/dark themes follow `html[data-theme]` (the shell
    toggle) or `prefers-color-scheme` with the brand palette; each chart panel shows a
    skeleton until the island paints (or reports an error).
    CSP is unchanged: the island needs no `eval`, inline script or other origin.
  - Everything under `static/` is `go:embed`ed and served with content-hashed URLs. The brand
    SVGs in `static/brand/` are copies of `assets/brand/` (palette in its README).
- **Tests:** `web_test.go` (httptest with fake QueryHandler/AuthProvider): `session_test.go` (restart, tamper, timeouts, rotation, logout, rate limits); login/CSRF/cookies,
  redirects, catalog, table detail (columns/preview/details, 404, nullable), admin-only nav, shell
  markers, run selection, query, truncation, errors, escaping, `errPos`, static, Serve lifecycle; `dashboards_test.go`
  (fake SemanticQuerier: render, filters, cross-filter, cache by snapshot/role, role without access, LRU); `console_test.go`
  (fake JobsConsole/AdminCaller/AuditReader: read-only jobs for non-admins, 403 on actions and /admin, CSRF, actions reach the core,
  secrets shown once and not to another session, governance errors with draft, audit filters/paging, cron wording, DAG layout, SSE) and
  `cmd/duct/console_test.go` (`TestE2EWebConsole` against a real `duct serve`), `cmd/duct/notebooks_console_test.go`
  (`TestNotebooksConsole` with a fake marimo, `TestNotebooksIdle`, `TestNotebooksMarimo` with the real one).
- **Status:** experimental (M5 web + dashboards + Jobs/Admin + Notebooks).
