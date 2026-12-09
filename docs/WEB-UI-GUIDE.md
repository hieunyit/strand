# Strand Web UI Architecture & Design Guide

Updated: 2026-11-29, matches `main` (commit d681703).

## 1. Executive Summary & Inventory

Strand Web UI is an operational dashboard for high-throughput distributed CDC replication pipelines (MySQL, PostgreSQL, MariaDB, MongoDB). This document establishes standard patterns, shared components, and a single cohesive page skeleton across all views, eliminating one-off markup and visual inconsistencies.

### 1.1 Complete Page & Tab Inventory

| Page Path | Purpose | Key Sub-views / Tabs | Status & Summary Strip | Primary Actions |
| :--- | :--- | :--- | :--- | :--- |
| `/login` | Sign-in | Brand panel with the data path, form card; first-login password change (new + confirm) | Plain-HTTP warning when the page is not served over TLS (directly or behind a proxy declared with `secure_cookies`); Caps Lock hint | Sign in, show/hide password, English/Vietnamese switch. `next=` is followed only when it is a same-site path (no `//`, `\`, spaces or control characters) |
| `/` | System Overview | Needs-attention list (pipelines and backup jobs), pipelines needing attention first | 5 KPI cards (Pipelines, Needs attention, Max lag, Rows/s 30 s avg, Snapshot tables), state chips linking to `/pipelines?state=...`; Data protection strip (Protected sources, Failing jobs, RPO breaches, Last test restore) when backups are available | Link to `/pipelines`, `/backups` |
| `/pipelines` | Pipelines Directory | Sortable list of all registered pipelines; bulk select (operator) | Registered count, match count | Search, tag filter, Engine and State dropdowns, Clear filters, bulk Start / Stop; "New pipeline" (admin only) |
| `/pipelines/new` | Pipeline Creation (admin) | 4-step wizard: Source, Target, Tables & options, Review | Step indicator | Test source / target connection (operator or admin; sends `tls_mode`), List source databases, Next / Back, Create and validate |
| `/pipelines/{name}` | Pipeline Detail | Up to 11 tabs (see below); tabs that do not apply to the engines are hidden and their URLs redirect to the pipeline | `pipeline-head` (state badge, reason, sampled time); Data path card shows the CDC state next to the verification result | Start, Pause / Resume, Stop, More (Restart, Enable / Disable at boot for systemd), Doctor (admin, pipeline stopped); Delete is in the Config tab |
| ↳ `/pipelines/{name}` (Overview) | Data path, Run, History | Data path (source → Strand → target), verification badge (Verified, Partly verified, Data mismatch, Not verified yet, X/Y tables) with the tables not verified and why; Run card (epoch, uptime, start position, commit order, governor) | Chart range 1 h / 6 h / 24 h / 7 d (longer ranges from the metadata database) | Throttle form (operator, SQL pipelines, reachable) |
| ↳ `/tables` | Table Snapshot Progress & CDC activity | Running list, per-table status, "In scope via" (YAML or Added at runtime), progress, rows copied / estimate, Last sync, Changes, ETA, row key, ranges; quiet-table detection | Snapshot progress bar, status chips (All, Running, Pending, Done), CDC activity line (tables changed in 5 min / 1 h, rows since start, quiet tables) | Search, Sort select and clickable column headers, Last sync filter, Rows filter, Export CSV (`/pipelines/{name}/tables.csv`, every matching table); Snapshot control and Add tables (operator); large lists are paged by the server |
| ↳ `/tables/{table}` | Table page | Table facts, CDC activity (60 one-minute points), recent events about the table | Quiet rule values | Verify this table / collection |
| ↳ `/checkpoint` | CDC Checkpoint | Applied position, epoch, updated time, start position, compaction lag | | Rewind checkpoint (admin; MySQL → MySQL, running; retype the name) |
| ↳ `/errors` | Errors & Diagnostics | Recent warnings/errors of the running process (last 200, live), entries from the log tail, last exit explanation | | Link to Logs |
| ↳ `/config` | Pipeline Config | Pipeline tags, Settings form (Source, Target, Tables, Initial copy, Verification, Speed & safety, Logging; read-only for viewer/operator; no YAML shown; Download YAML), Previous versions (admin: compare, restore), Pipeline credentials (admin; encrypted in the metadata database, write-only `********`) | Config path, validation result, disk-conflict and missing-file banners | Validate, Save (optionally restart), Save credentials, Restore file / Remove from registry, Danger zone: Delete pipeline (admin, retype the name; refused when the stop fails or a `strand sync` still runs with the config) |
| ↳ `/logs` | Log Tail | Monospace log tail, live when following | Source (journal or file), following status | Level filters, Follow live tail, Jump to latest, Wrap lines, Copy log, Show 1000 lines |
| ↳ `/jobs` | Pipeline Jobs | Verify (operator), Preflight (doctor, admin), Plan, job history | | Run verify, Run doctor, Run plan |
| ↳ `/repair` | Repair Wizard | Guided steps: begin, wait for the lag and stop, repair, start (same engine on both sides, not MongoDB) | Step progress, job output tail, history | Begin, Stop the pipeline, Run repair, Start the pipeline, Close the wizard |
| ↳ `/promote` | Promotion Wizard | Promote state; decision card when the CLI exits 10 (fenced state, options, suggested sequence values) (not MongoDB) | Step progress, job output tail, history | Check state (dry-run), Promote, Failover (retype the name), Close the wizard |
| ↳ `/schema` | Schema Evolution | Plan and pending DDL barriers (not MongoDB) | | Plan, Schema diff, Approve (dry run), Approve, Init (dry run) |
| ↳ `/objects` | Database Objects | Non-table objects (MySQL → MySQL only) | Phase select (pre, users, post) | List objects, Apply phase |
| `/jobs` | Global Jobs Directory | Pipeline commands and backup operations | Running count | Search, Kind, State and Origin filters |
| `/jobs/{id}` | Job Execution Detail | Output (live while running) and properties | Job status badge, exit code | Cancel job, Copy output, Download export (export jobs) |
| `/backups` | Backup Dashboard | Protected sources, needs attention, 14-day activity, recent verification | Backup KPIs, standby/repository/key banners | Prometheus metrics, Edit, View log |
| `/backups/jobs`, `/backups/jobs/{id}` | Backup Jobs | Job list with filters and bulk actions; job detail tabs Overview, Runs, Restore points, Settings, Activity | Last runs, next run | New backup job (wizard: Source, Schedule and retention, Storage and protection, Verify and review; admin), Run now, Pause, Resume, Delete, Cancel run, Convert to connection (legacy inline jobs; the job's TLS mode and CA move to the new connection) |
| `/backups/catalog`, `/backups/catalog/{id}` | Restore Points | Paged catalog, backup detail | Recovery window | Restore, Verify, Set / release legal hold, Copy to repository (Start copy), Download manifest, Delete |
| `/backups/restore` | Restore Wizard | 4 steps: Restore point, Target (saved connection, new database or empty MongoDB deployment), Advanced, Confirm | Recovery window | Test connection, Start restore |
| Backup resources | Section (tab strip) | `/backups/connections`, `/backups/repositories`, `/backups/policies`, `/backups/keys` (admin), `/backups/notifications` (admin), `/backups/tools` (admin) | Last test status | New connection / repository / policy, Test connection |
| Reports | Section (tab strip) | `/backups/reports`, `/backups/activity` (admin) | Period summary (UTC+7) | Export CSV |
| Tools | Section (tab strip, admin) | `/archive`, `/tunnels` (Hosts and Accounts tabs, active tunnels), `/tools/spool-inspect` | Running archivers / tunnels | Start / Stop archiver, Add host (Show fingerprint, confirm it, Check and save), Add account, Stop tunnel, Scan inventory |
| `/users` | User management (admin) | Users list, new-user drawer | Generated password / token notices | Create, Disable / Enable, Reset password, Revoke tokens, Delete |
| `/account` | My account | Profile, API tokens, active sessions | Role badge | Change password, New API token, Revoke, Sign out other sessions |
| Settings | Section (tab strip) | `/settings` (General), `/settings?section=security`, `/settings?section=audit`, `/settings?section=about` (Runtime), `/settings/db` (all admin), `/mcp`, `/help/schema` | | |
| `/settings` | System Settings (admin) | General: environment name and colour, default language, scan globs, directory for new pipelines, stop pipelines on shutdown, sample interval. Security: secure cookies, trust X-Forwarded-For. Audit: retention, archive, rotation. Runtime: listen, TLS, plain HTTP, state directory, metadata store (read-only) | Value source (env, database, web.yaml, default) | Save settings |
| `/settings/db` | Metadata DB Admin | PostgreSQL metadata migration, export, import of legacy metadata | Migration report | Dry-run migration, Apply migration, Export database |
| `/mcp` | Model Context Protocol | How to connect `strand mcp` (read-only stdio server), allowlisted tools, recent calls | Read-only badge | Copy command |
| `/help/schema` | Config Reference | JSON schema of the pipeline configuration (read-only view) | | Download Schema link (points to `/api/v1/config/schema`, which the server does not register: it answers 404) |
| `/tools/spool-inspect`| Spool Sidecar Inspector| Read-only spool inventory | Scan results | Scan inventory |

Pipeline tabs follow the engines: a MongoDB pipeline has Overview, Tables, Checkpoint, Errors, Config, Logs and Jobs; Objects is MySQL → MySQL only; Repair needs the same engine on both sides. The tab strip shows Overview, Tables, Errors, Logs and Config; the other tabs are links in the "Advanced operations" list below it. The seed wizard is gone: `/pipelines/{name}/seed` redirects to the pipeline and the seed actions answer 501 without running anything; seeding stays a CLI task (`strand seed plan` / `strand seed apply`).

In the New pipeline wizard, MySQL, MariaDB and PostgreSQL endpoints have a TLS choice: Default (MySQL off, PostgreSQL `sslmode=prefer`), Encrypt without checking the certificate (`require`), or Encrypt and check the certificate (`verify-full`). Tables without a usable key need "Allow full-row matching for tables without a key" (`keyless: full_row`) and an initial copy on the target; for MariaDB/MySQL → MySQL the wizard can also copy those tables and their foreign-key groups automatically (`auto_seed`, Start position left blank). Pipeline credentials are encrypted in the metadata database, not written to a plaintext `.env` file. Each endpoint can use a saved SSH host.

Saved SSH hosts (Tools > SSH Tunnels) are trusted by fingerprint: Show fingerprint reads the server's host key, the operator confirms it against a trusted copy, and the confirmed key is stored with the host. Changing the host or port asks for the fingerprint again. An account (user plus key or password, encrypted) can be shared by several hosts. Tunnels without a stored host key use the Web service's known_hosts: `STRAND_WEB_SSH_KNOWN_HOSTS` (absolute path) or the service account's `~/.ssh/known_hosts`. In Compose, mount that file read-only and use its container path.

---

## 2. Identified Design & Ergonomic Inconsistencies

1. **Inconsistent Page Skeleton:**
   - Some pages started with `<section class="card"><h2>` immediately, while others had KPI cards or toolbars.
   - Breadcrumbs were completely missing, leaving deep tabs (e.g. `/pipelines/orders/tables`) disorienting for operators.
   - Action buttons (Start, Stop, Delete, Add) were placed in disparate headers, cards, or floating divs without standard visual hierarchy.

2. **Fragmented Tabs Implementation:**
   - Pipeline detail tabs (`<nav class="tabs"><a ...>`) used anchor tags with server-side routes.
   - Backup tabs (`.b-tabs > button.b-tab`) used client-side tab switching with completely different markup, CSS classes, and active indicators.
   - Inconsistent accessibility markup: missing `role="tablist"`, `role="tab"`, `aria-selected`, and arrow keyboard navigation.

3. **Ad-hoc Status & Metric Displays:**
   - Different pages displayed metrics with conflicting font-weights, tabular numerals, units, and decimal precisions (e.g., `s`, `sec`, `seconds`).
   - Lack of unified badge classes for states (`st-synced`, `st-running`, `st-failed`, `st-paused`).

4. **Form Markup & Validation Variations:**
   - Field labels and inputs had varying margins, error message positions, and required indicators.
   - Error handling from API calls was custom in each page rather than parsing standardized `{error, fields}` payloads.

5. **CLI Features Absent from the Web Console:**
   - Binlog archiving (`strand archive binlog`), SSH tunneling (`strand tunnel open`), export downloads (`strand export`), config JSON schema (`strand config schema`), spool inspection (`strand spool-inspect`), preflight (`strand doctor`), and metadata database migrations (`strand web db`) were previously CLI-only and are now in the console.
   - Seeding (`strand seed plan` / `strand seed apply`) stays CLI-only: the former seed wizard only moved its saved step without running anything, so it was removed and its actions answer 501.

---

## 3. The Unified Page Skeleton

Every page in Strand Web UI strictly adheres to the following structural hierarchy inside `#content`:

```html
<!-- 1. Breadcrumb Navigation -->
<nav class="breadcrumb" aria-label="Breadcrumb">
  <ol>
    <li><a href="/">Overview</a></li>
    <li><a href="/pipelines">Pipelines</a></li>
    <li><span aria-current="page">orders</span></li>
  </ol>
</nav>

<!-- 2. Page Header: Title, Subtitle, and Primary Actions -->
<header class="pagehead">
  <div class="pagehead-title">
    <h1>orders</h1>
    <p class="pagehead-sub">MySQL 8.0 &rarr; PostgreSQL 16 &middot; background mode &middot; pid 18429</p>
  </div>
  <div class="pagehead-actions" role="toolbar" aria-label="Page actions">
    <!-- Secondary actions (ghost / default) then Primary action -->
    <button type="button" class="btn" data-action="restart">Restart</button>
    <button type="button" class="btn danger" data-action="stop">Stop</button>
    <button type="button" class="btn primary" data-action="start">Start</button>
  </div>
</header>

<!-- 3a. Section tab strip (pages that belong to a section: Tools, Backup resources, Reports, Settings) -->
<nav class="tabs sectiontabs" data-section="tools" aria-label="Section pages">
  <a class="tab active" href="/archive" aria-current="page">...</a>
</nav>

<!-- 3b. Status / Summary Strip (Optional per page) -->
<section class="summary-strip" aria-label="Pipeline status summary">
  <!-- Key metrics, KPI pills, or pipeline-head -->
</section>

<!-- 4. Tab Navigation (Where page has sub-views) -->
<nav class="tabs" aria-label="Pipeline sections">
  <a href="/pipelines/orders" class="tab active" aria-current="page">
    <svg class="ic"><use href="/static/icons.svg#i-graph"/></svg><span>Overview</span>
  </a>
  <a href="/pipelines/orders/tables" class="tab">
    <svg class="ic"><use href="/static/icons.svg#i-table"/></svg><span>Tables</span>
  </a>
  <!-- Errors, Logs, Config; the other tabs are listed under "Advanced operations" -->
</nav>

<!-- 5. Content Cards -->
<div class="page-content">
  <section class="card">
    <div class="cardhead">
      <h2>Section Title</h2>
    </div>
    <!-- Card Body -->
  </section>
</div>
```

---

## 4. Shared Component Catalog

### 4.1 Card (`.card`)
White/dark elevated surface with subtle border, 12px radius, and standard padding.
- Header: `.cardhead` with `h2` and optional actions/controls.
- Footnote/Helper: `.muted.small`.

### 4.2 Data Table (`table.data-table.grid` inside `.tablewrap`)
- Responsive scroll container (`.tablewrap`), sortable column headers (`th button.sortbtn[data-sort]`; the Tables tab uses `data-tsort`, and links instead of buttons when the server pages the list), ARIA sort indications (`th[aria-sort="ascending|descending|none"]`).
- Right-aligned tabular numeric data (`td.r.c-num`).
- Monospace identifier columns (`td.mono`).
- Empty state row: `tr.empty > td > .empty-state`.
- No-match row for client filters: `tr.nomatch[hidden]`.

### 4.3 Key-Value List (`dl.kv`)
Two-column semantic definition list for system metadata, configuration values, and detail inspectors:
```html
<dl class="kv">
  <dt>Pipeline ID</dt>
  <dd class="mono">orders_v2</dd>
  <dt>Source Host</dt>
  <dd class="mono">10.0.1.25:3306</dd>
</dl>
```

### 4.4 Badge & Status Pill (`.badge`)
Consistent status indicator: the class is `st-<state>` from `stateClass` (`internal/web/state_map.go`), the single state → tone map; unknown states get `st-neutral`. The badge text is always the state itself.
- success: `.badge.st-synced`, `st-done`, `st-ok`, `st-verified`, ...
- info: `.badge.st-bootstrapping`, `st-running`, `st-starting`, `st-pending`, ...
- warning: `st-stale`, `st-partial`, `st-missed`, `st-interrupted`, ...
- danger: `.badge.st-failed`, `st-error`, `st-unreachable`, `st-rpo_breach`
- neutral: `.badge.st-paused`, `.badge.st-stopped`, `st-disabled`, `st-unknown`, ...

### 4.5 Form Controls & Field Grid (`.field-grid`)
- Field container: `label.field` containing `<span class="field-label">` (with optional `<span class="req">*</span>` or `<span class="opt">optional</span>`), `<input|select|textarea>`, optional `<small class="field-hint">`, and `<span class="field-error" hidden>`.
- Responsive grid `.field-grid` (with `cols-1` ... `cols-4`); `.field.span-all` spans the whole row.

### 4.6 Buttons (`.btn`)
- Variants: `.btn` (default secondary), `.btn.primary`, `.btn.danger`, `.btn.ghost`.
- Sizes: `.btn.small` / `.btn.sm` (tables/lists), default (`.btn.lg` exists in the stylesheet but no page uses it).
- Extension point: every mutating button carries `data-action="..."` for RBAC enforcement.

### 4.7 Modals & Dialogs (`dialog.dlg#confirm`)
Native `<dialog>` with focus trapping, confirmation prompt (`data-confirm`, `data-confirm-title`, `data-confirm-label`, `data-confirm-danger`), optional retyping of the pipeline name (`data-retype`), Cancel button, and Confirm button. A second dialog, `dialog#qsearch`, is the quick search (Ctrl+K).

### 4.8 Toast Notifications (`#toast`)
Fixed bottom-right notification pill with polite ARIA live region, distinct success and error themes, and click-to-dismiss.

### 4.9 Inline Alerts (`.alert`)
Standard alert banner for contextual notifications:
- `.alert.alert-info`
- `.alert.alert-warn`
- `.alert.alert-error`
- `.alert.alert-success`

### 4.10 Empty States (`.empty-state`)
Centered illustration/icon, bold title, descriptive subtitle, and optional call-to-action button for tables or sections with no records.

### 4.11 Code and Log Viewer (`pre.code.log`)
Monospace dark container with auto-scroll preservation, line wrap toggling, and keyboard navigation.

---

### 4.12 Colour theme and contrast

- Light and dark palettes are CSS custom properties (`--tt-*`) in `static/app.css`: `prefers-color-scheme` for Auto, `html[data-theme=light|dark]` for an explicit choice. The server renders the account's theme on `<html>` (`data-theme-pref`, `data-theme`) so there is no flash; `static/theme.js` falls back to localStorage when there is no account (sign-in page).
- WCAG 2.2 AA is checked by `TestPaletteContrastWCAG`: text pairs 4.5:1, form field outlines (`--tt-border-input`) 3:1, in both palettes. Add new colour pairs to that test.
- Inputs replace the focus outline with a border and box-shadow; `@media (forced-colors: active)` restores an outline because forced-colours mode drops box-shadow.

## 5. Standard Formatting Rules

1. **Units:**
   - Lag: `0.25 s` (under 10 s), `12.3 s` (under 1 min), `4m 05s`, `2h 03m` (`fmtLag`). The Overview Max lag tile shows `-` with "no pipelines" or "no lag data yet" until a lag is measured, and "every pipeline at 0 s" for a measured 0.
   - Uptimes: `h m s`.
   - Throughput: `rows/s` and `txn/s` (always lowercase with forward slash).
   - Sizes: `B`, `KiB`, `MiB`, `GiB` (1024-based, `fmtBytes`).
2. **Timestamps:**
   - Display: date-time with second precision in a fixed UTC+7 zone, whatever the server or browser zone (`2026-11-20 12:45:00 UTC+7`; `internal/web/time_display.go`).
   - ISO 8601 attributes: `<time datetime="YYYY-MM-DDTHH:mm:ssZ07:00">`.
   - Relative timestamps: `updated 5s ago`, `2m ago`.
3. **Numbers:**
   - Formatted with thousand separators: `1,250,000`.
   - Tabular numerals enabled via font feature settings (`tabular-nums`).
4. **API Errors:**
   - Handled via `renderApiErrors(container, res)` (`static/app.js`) mapping `{error: string, fields: Record<string, string>}` to an `.alert.alert-error` and the `.field-error` span of each named field.
