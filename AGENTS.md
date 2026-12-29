# AGENTS.md

Operating guide for agents working on **MyGo-MediaCore** (`github.com/YuanZhe-99/MyGo-MediaCore`).
This file holds **only** rules about how agents must work in this repository. Everything describing
what the module *is* or *does* belongs in `doc/en-us/` — see
[Reading order and documentation navigation](#3-reading-order-and-documentation-navigation).

## 1. Project Positioning and Working Scope

MyGo-MediaCore provides domain-neutral local media library storage, non-destructive scanning and
organization, loopback and pinned mutual-TLS 1.3 peer streaming, bilateral synchronization,
multi-node backups, permanent AV1 optimization, managed FFmpeg and download transfer services,
optional online adapter contracts with isolated website browsing and playback, independent viewing
sessions, reusable reactive UI panels, and Android host bindings for Windows, macOS, Linux, and
Android.

Treat the user's message as the change request: plan, implement, verify, report.

## 2. Required Workflow

1. **Treat the user's message as the modification request.**
2. **Before any edit, run pre-flight checks — every time, not only for releases:**
   - `git fetch` every remote (`origin` and `github`) and check whether the local branch is behind
     or diverged. Resolve any divergence before starting, preserving uncommitted work.
   - Check the latest stable Go release, the latest upstream `github.com/egoist/mygo` tag,
     `github.com/YuanZhe-99/MyGo-UI`, `github.com/YuanZhe-99/MyGo-Network`, and
     `github.com/YuanZhe-99/MyGo-Helper` (`GOWORK=off go list -m -u all`). Repeat both checks right
     before a release commit.
3. **Read in order** per [Reading order](#reading-order). Plan non-trivial work in `PLAN.md` and
   delete finished items as soon as they land.
4. **Keep changes scoped.** Preserve unrelated work in the tree.
5. **Test-first bug fixes.** Add a failing regression test before fixing a bug, verify the narrow
   case first, and then run the full verification gate.
6. **Update documentation in the same change set** per
   [Documentation authoring standards and long-term maintenance rules](#4-documentation-authoring-standards-and-long-term-maintenance-rules).
7. **Verify** per [Build, test, and verification gates](#10-build-test-and-verification-gates).
8. **Report briefly, in English and Chinese:** what changed, concrete verification evidence, gaps or
   checks that could not be run on the current host, the checked Go / MyGo / MyGo-UI / module
   versions, and the configured remotes (masked per
   [Git, remotes, and commit conventions](#12-git-remotes-and-commit-conventions)).
9. **Never release, tag, or push without explicit confirmation.** The user decides when to commit a
   release, tag, and push.

## 3. Reading Order and Documentation Navigation

### Reading order

When you need to understand code, read in this order and stop as soon as you have what you need:

1. **`doc/en-us/`** — start here, always: `README.md` for the documentation map and pinned versions,
   `architecture.md` for system boundaries and invariants, `functions/INDEX.md` to locate the owning
   package, and the relevant topic pages (`user-guide.md`, `downloads.md`, `online-adapters.md`,
   `watchparty.md`, `platform-notes.md`, `development.md`, `third-party.md`).
2. **Comments in the source** — the Function Explanation Layer on each type, function, and method.
3. **The implementation** — to confirm exact behavior before changing it, or when docs and comments
   do not go deep enough.

Where docs and code disagree on something you are about to change, confirm against the source and
fix the docs in the same change set. Follow `.agents/skills/mygo-maintenance` whenever modifying
MyGo UI or native bindings.

### Where to read what

| Question | Read |
|---|---|
| Active multi-step implementation plan (only while a plan is open) | `PLAN.md` |
| Documentation map and pinned toolchain / runtime versions | `doc/en-us/README.md` |
| Host bootstrap, library management, pairing, sync, AV1, downloads, online adapters, website playback, independent viewing, Android integration | `doc/en-us/user-guide.md` |
| Optional independent viewing sessions and playback coordination | `doc/en-us/watchparty.md` |
| Browsing, category, search, playback and magnet interfaces, isolated website sessions and embedded players | `doc/en-us/online-adapters.md` |
| Host policy freeze, triple-database upgrade boundary, scanning, sync, streaming, AV1, mobile bridges | `doc/en-us/architecture.md` |
| Package-by-package directory of responsibilities and primary exported entry points | `doc/en-us/functions/INDEX.md` |
| Download panel mounts, mTLS delegation protocol, staging ownership, desktop & Android aria2 builds | `doc/en-us/downloads.md` |
| Per-platform OS mechanisms, capabilities, verification scope, and limitations (Windows, macOS, Linux, Android) | `doc/en-us/platform-notes.md` |
| Build prerequisites, standalone verification gate, SQLite scale-test deadlines, external `go.work` setup, CI and release pipelines, native macOS vs. Linux-hosted Darwin verification | `doc/en-us/development.md` |
| AGPL-3.0-only module boundary, MIT/BSD/Apache dependencies, optional FFmpeg, aria2 & EasyTier redistribution rules | `doc/en-us/third-party.md`, `THIRD_PARTY_NOTICES.md` |
| Structural mirror rules (`tools/checkdocs`) and English–Chinese glossary | `doc/en-us/translation-guide.md` |
| Release changelog and historical Go / MyGo / MyGo-UI version checks | `doc/en-us/version-history.md` |
| MyGo reactive UI and native module maintenance conventions | `.agents/skills/mygo-maintenance/SKILL.md` |

## 4. Documentation Authoring Standards and Long-Term Maintenance Rules

**Docs are the primary artifact. Update them in the same change set as code, and never let them
drift.** Put module and architecture explanations in `doc/`, never in `AGENTS.md`. Follow all twelve
long-term documentation rules:

1. **Distinct document responsibilities.**
   - **Root `README.md`**: Public landing page for evaluators and integrators — module positioning
     and design goals, supported platforms table, package map and grouped capabilities,
     installation (`go get` with the current published tag) and version compatibility, minimal
     compilable host bootstrap, platform/security/network transparency, source verification
     commands, bilingual documentation links, and AGPL-3.0-only and third-party license clarity. Do
     not paste release notes or bilingual paragraph duplicates into `README.md`.
   - **`doc/*/user-guide.md`**: Task-oriented integration and operational guide covering host
     initialization, local library scanning and organization, loopback API and streaming, managed
     FFmpeg and AV1 optimization, mTLS pairing and bilateral sync, downloads and UI mounting, online
     adapters and website playback, independent viewing, Android host wiring, and safe
     upgrades/diagnostics. Update it whenever integration workflows or public routes change.
   - **Concept and topic docs** (`architecture.md`, `downloads.md`, `online-adapters.md`,
     `watchparty.md`, `platform-notes.md`, `third-party.md`, `translation-guide.md`):
     Authoritative, timeless specifications of **current** design and behavior. `platform-notes.md`
     summarizes per-platform OS mechanisms, automated/live verification scope, and current known
     limitations — never dated lab-notebook entries.
   - **Developer, CI, and release docs** (`development.md`): Prerequisites, the standalone gate,
     scale-test deadlines, workspace rules, CI/release pipelines, runner isolation, and native macOS
     vs. Linux-hosted Darwin verification boundaries.
   - **`doc/*/version-history.md`**: Add an entry for each tagged release recording checked Go,
     MyGo, and MyGo-UI versions. Historical progression belongs here only.
2. **Audience, tone, and strict domain neutrality.** Write for general users and external
   developers — never as progress reports to the maintainer. Do not write dated QA run logs, debug
   diaries, commit blurbs, experiment logs, AI transcripts, or references to "this pass" or a
   maintainer's test machine in `README.md` or `doc/`. **Enforce strict domain neutrality
   (`guard/TestNoDomainLeak`).** Never mention downstream host application names, private product
   names, website or catalog/provider brands, or domain-specific catalog/provider terms anywhere in
   file paths, Go code, `README.md`, `AGENTS.md`, or `doc/`. All examples must remain generic and
   pass `go test ./guard/...`.
3. **Platform neutrality and source-verified accuracy.** Windows, macOS, Linux, and Android are
   supported first-class targets. Never describe one operating system as the "primary development
   OS" or call other platforms "experimental backends". Document concrete OS mechanisms,
   verification scope, honest Beta/unimplemented boundaries, and real platform limitations
   objectively in `platform-notes.md`, and verify every statement against current source.
4. **No patch accumulation, plan IDs, or inline changelogs.** Integrate edits into their proper
   sections; never prepend or append raw patch summaries to the top or bottom of a file. Do not
   narrate version or migration history inside concept docs (avoid `"In v0.1.5..."`,
   `"Media migration 20 upgrades..."`). Active multi-step plans live **only** in `PLAN.md` — never
   in `doc/` or `README.md` — and `doc/` must never cite `PLAN.md` milestone, section, or workflow IDs
   (such as `"Workflow 06"` or `"PLAN.md §10"`). Remove items from `PLAN.md` as soon as they are
   done, move durable contracts into `doc/`, and delete `PLAN.md` when the plan is complete.
5. **`doc/*/functions/INDEX.md` single-package rows.** Strictly **one row per package** across every
   package in the repository (`GOWORK=off go list ./...`), naming the package's responsibility and
   primary exported entry declarations. Never add multi-package rows, unexported helper names, or
   commit-scoped rows; merge new symbols into their owning package's row and remove rows for
   deleted or moved packages.
6. **Bilingual structural mirroring and terminology.** Every language directory under `doc/`
   (`en-us` and `zh-cn`) mirrors `doc/en-us/` file-for-file: identical file names, heading levels
   and counts, table row counts, and byte-identical fenced code blocks. `doc/en-us/` is
   authoritative; translate updates into natural, idiomatic Simplified Chinese in `doc/zh-cn/` in
   the same change set per `doc/en-us/translation-guide.md`, keeping MyGo-series terminology
   consistent and adding new domain terms to its glossary. `go run ./tools/checkdocs` must pass.
7. **Links, anchors, and doc references.** Preserve section heading anchors referenced by Go
   comments, `version-history.md`, `README.md`, `AGENTS.md`, or sibling docs (or update all incoming
   links in the same change set). `doc/zh-cn/` links point to `doc/zh-cn/` files and Chinese anchors.
8. **Same-change-set synchronization.** Any change to behavior, storage schema, local `/api/v1/*`
   routes, peer `/peer/v1/*` protocol, reusable UI components, public Go declarations, platform
   support, dependencies, or build/CI/release workflows updates the affected docs and the owning row
   in `functions/INDEX.md` in the **same change set**.
9. **Navigation synchronization.** When adding, merging, renaming, or reorganizing topic docs, update
   `doc/*/README.md` and the [Where to read what](#where-to-read-what) table in the same change set.
10. **Read whole sections before editing.** Read the full target section before changing it and
    weave new facts into the existing structure instead of appending summaries.
11. **Documentation gates are mandatory.** `go run ./tools/checkdocs`, relative link and `#anchor`
    validation, and `go test ./guard/...` must pass for every documentation change. Never weaken or
    bypass `tools/checkdocs` or `guard`.
12. **Documentation-only changes never release.** Documentation-only changes do not bump versions,
    add unreleased version headers, create tags, or trigger formal releases.

## 5. Code and Comment Conventions

**Function Explanation Layer.** Every type, function, and method carries a Go doc comment whose
first sentence states its purpose in godoc style (`"Open initializes …"`). Non-trivial declarations
add concise lines where relevant:

- `Inputs:` important parameters and constraints
- `Returns:` what the caller receives
- `Side effects:` database, file, network, process, or UI mutations
- `Notes:` concurrency rules, assumptions, edge cases, invariants

Keep comments current in the same change set as the code: they are the second layer of the reading
order, and stale comments cause faulty changes.

## 6. Architecture Constraints and Critical Behavior Contract

Fix reusable online behavior here first. Put transport, domain validation, sessions,
document loading and playback relay changes in `online/web`, and native engine and
website player lifecycle changes in `mediagui`. Add generic regression tests here.
Keep actual websites, route rules, selectors, branding, localized views and user
preferences in the host. Verify downstream integration with an external workspace
before publishing the module and updating host dependencies.

Do not change any of these invariants without explicit confirmation from the user:

- **Host ownership and public imports.** The host owns naming, catalog-code matching, metadata
  providers, localization, storage conventions, OS credential service names, key aliases, and
  platform permissions (`domain.Install`, `fetchcore.InstallCatalog`). Exclude all provider-specific
  and product-specific code or data (`guard/TestNoDomainLeak`). External consumers import only
  public packages of this module.
- **Persisted identifiers and triple-database isolation.** Preserve persisted `NodeID`, `LibraryID`,
  `MediaID`, `EditionID`, and `FileID` semantics across upgrades; recognized normalized catalog
  codes derive deterministic `MediaID` values via the frozen `DomainSpec`, while local unmatched
  works, editions, and files retain stable random IDs. Keep physical isolation across `catalog.db`
  (lightweight availability index only — never titles, covers, synopses, or file paths), `media.db`
  (local works, editions, files, field locks, peer endpoints, download tables), and `userdata.db`
  (private favorites, ratings, per-edition progress, watch history, oplog).
- **Safe upgrades and bounded snapshots.** Hold `platform.LockDataDir` during operation and schema
  upgrades. Any pending schema migration in `storage.Open` requires a verified `VACUUM INTO`
  snapshot before mutating tables; `db/.schema-upgrading` triggers automatic rollback from
  `upgrade-backup-pre-migrate` on the next open, `storage.RestoreSnapshot` runs only with closed DB
  handles, and `updater.DefaultMaxBackups` (`7`) bounds retained `upgrade-backup-*` directories.
- **Zero-overwrite files and non-auto-resuming root guards.** Never overwrite existing media files
  (`safefs`). Unreadable, missing, or token-mismatched library roots and mass-vanish thresholds pause
  the library under `SyncLibraryGuard` and never justify deletions; local guards remain paused until
  explicit user resume and never auto-resume on startup.
- **Loopback API and pinned mutual-TLS peer security.** `server.Server` refuses non-loopback binds
  when remote access is disabled and requires an in-memory `>= 32`-character printable ASCII bearer
  token on all `/api/v1/*` routes. Peer routes (`/peer/v1/*`) require mutual TLS 1.3 with Ed25519
  certificate pinning (`peer.Server.HandleAuthenticated`) plus per-operation library grants, filter
  out proxy TUNs, container bridges, and RFC 2544 Fake-IP (`198.18.0.0/15`) addresses, and dial
  endpoints strictly in `Tier 1` (local manual) > `Tier 2` (peer-shared manual) > `Tier 3`
  (auto-discovered) order.
- **Paired grants vs. explicit bilateral file sync.** Pairing grants streaming (`stream`), delegated
  downloads (`can_download`), personal-data oplog sync (`can_sync_userdata`), and desktop AV1 worker
  assistance (`can_av1`) across regular local libraries (excluding internal `<dataDir>/cache/offline`
  caches). Symmetric file synchronization (`sync`) requires a durable `sync_requests` invitation and
  explicit recipient target-library acceptance (desktop nodes only; mobile peers never use full
  `sync`). Downgrading `sync` to `stream` notifies the peer bilaterally, unpairing notifies online
  peers (`POST /peer/v1/unpair`) and converges offline peers via pinned `403 peer_revoked`, and
  re-pairing resets prior sync state symmetrically (`Store.ResetPeerSessionOnPair`).
- **Download staging, secrets, and redaction.** Peers supply only a library ID, client request ID,
  and transfer source — never file paths, executable names, engine arguments, or RPC secrets.
  Interrupted transfers resume only in `.owner`-verified staging directories created by the
  scheduler. Credentials live in `platform.SecretStore`; logs, diagnostics
  (`Node.ExportDiagnosticsBundle`), and notifications scrub filesystem paths and secrets.
- **External tools and AGPL-3.0-only boundary.** This module is licensed under **AGPL-3.0-only**.
  On desktop, FFmpeg/FFprobe, aria2, and optional standalone `easytier-core`/`easytier-cli` execute
  strictly as separate child processes downloaded on demand (`ffmpegbin.Install`, `download.Install`,
  and `MyGo-Network/etcores`) with SHA-256 verification. On Android, unified builds bundle
  16 KB-aligned `libaria2c.so` (`tools/build_android_aria2.sh`) and `libeasytier_ffi.so`
  (`tools/build_android_easytier.sh`, EasyTier `v2.7.2` under LGPL-3.0-or-later, loaded via `dlopen`
  in `no_tun` mode) without committing binaries to git. Record upstream notices and preserve license
  boundaries in `THIRD_PARTY_NOTICES.md`.

## 7. UI, Interaction, and Internationalization Rules

- Follow `.agents/skills/mygo-maintenance`: mount reactive trees once (`ui.Show`, `ui.For`,
  `ui.Dynamic`, `ui.DynamicOn`), use stable item identities for `ui.For` keys, and post background
  results back through `Window.Update` or UI context posting.
- Keep all localized strings, theme colors, navigation structure, and window lifetimes owned by the
  host application; `mediagui` accepts host-supplied callbacks, colors, and lifetimes rather than
  hardcoding copy or global state.
- Host applications shipping localization catalogs also verify `go tool mygo i18n check -generated`.

## 8. Shared Modules and Cross-Repository Collaboration

Use `github.com/YuanZhe-99/MyGo-UI/reactive` in `mediagui` for window-local state. Follow
`mediagui/tasks.go` and pass the host's `reactive.ScrollRegistry` to `TaskLog` with a stable task
ID. Keep labels, colors, navigation, and window lifetime with the host. Keep storage, transfers, and
the headless node independent of UI packages. Read the resolved module's
`doc/en-us/architecture.md` and `doc/en-us/functions/INDEX.md` (in the directory reported by
`go list -m`) before adding a reusable control.

Use an external `go.work` outside this repository for joint development; never edit the Go module
cache or commit a `replace` directive. Fix shared controls in their own repository first. With
release authorization, publish `MyGo-UI` on both remotes and verify branch and tag CI before
recording the upgrade here.

## 9. Upstream Dependencies and Version Management

For a `MyGo-UI` upgrade, set `GOWORK=off`, clear `GOFLAGS`, replace `vX.Y.Z` with the published tag
in `go get github.com/YuanZhe-99/MyGo-UI@vX.Y.Z`, then run `go mod tidy`. Review `go.mod`, `go.sum`,
and the MIT notice in `THIRD_PARTY_NOTICES.md`. Confirm the replacement prints `<nil>` before
running the full [Build, test, and verification gates](#10-build-test-and-verification-gates):

```sh
export GOWORK=off GOFLAGS=
go mod download
go mod verify
go list -m -f '{{.Path}} {{.Version}} {{.Dir}} {{.Replace}}' github.com/YuanZhe-99/MyGo-UI
go test -mod=readonly -count=1 ./mediagui ./guard
```

- After upgrading `github.com/YuanZhe-99/MyGo-Network`, re-run the Android bridge template check
  (`tools/check-androidbridge.ps1 -NetworkRoot <resolved module dir>`, also enforced in CI) and
  update `doc/*/README.md` pinned versions.
- Whenever `go.mod`, Android Gradle dependencies, `ffmpegbin.DesktopVersion`, the pinned aria2 or
  EasyTier versions change, update the pinned version tables in `doc/*/README.md`,
  `doc/*/third-party.md`, and `THIRD_PARTY_NOTICES.md` in the same change set.

## 10. Build, Test, and Verification Gates

Iterate with cacheable tests such as `go test ./backup` and add affected consumers.
Keep Go caches by default. Reserve `-count=1` for specific checks and avoid uncached
whole-tree runs. Use small fixtures in `t.TempDir()` for generated media. The standalone
gate, CI and release requirements still apply.

Run the standalone verification gate with `GOWORK=off` and cleared `GOFLAGS`:

```sh
export GOWORK=off GOFLAGS=
gofmt -l .
go mod tidy -diff
go mod verify
go vet ./...
go test ./...
go test -race -timeout=45m ./...
CGO_ENABLED=0 go test ./...
go run ./tools/checkdocs
go tool mygo vet .
go tool mygo native check ./androidhost
```

- Use a CGO-supported target (such as Linux x64/ARM64, macOS, or Windows x64) for `-race`; allow 45
  minutes under `-race` so both 50,000-row SQLite scale scenarios run to completion on slower
  runners.
- Host applications with localization catalogs also run `go tool mygo i18n check -generated`.
- When changing `.github/workflows/*` or `.github/scripts/*`, also run
  `python3 -B -m unittest discover -s .github/scripts -p 'test_*.py'`.
- Inspect rendered UI output when changing `mediagui`, and verify native behavior on target OSes
  when changing `platform`, `ffmpegbin`, `download`, `download/transferhost`, or `androidhost`.
- **Never claim "verified" without executing the check;** state clearly what ran and any target
  checks that could not run on the current machine.

## 11. CI, Release, and Publishing Workflow

- Propose the next `v0.Y.Z` SemVer tag based on change scope (patch for bug fixes and small
  improvements; minor for new public packages, schema/protocol capabilities, or workflow changes).
- **Documentation-only changes** do not bump versions or create tags.
- Never tag or push without explicit user confirmation. Once confirmed:
  1. Re-check `git fetch` (`origin` and `github`), upstream Go / MyGo / MyGo-UI versions, and the
     full standalone `GOWORK=off` [verification gate](#10-build-test-and-verification-gates).
  2. Commit cleanly on `main`, including the `doc/en-us/version-history.md` entry and its
     `doc/zh-cn/version-history.md` mirror.
  3. Create an annotated tag `vX.Y.Z`.
  4. Push **the commit first** to both `origin` and `github` and wait for the full `main` push run
     of GitHub Actions `CI` (`.github/workflows/ci.yml`: `Test` and `Race` on `ubuntu-latest`,
     `windows-latest`, and `macos-latest`, ending in `Full verification`) to pass; then push the tag
     to both remotes and verify that `.github/workflows/release.yml` preflights, publishes, and
     audits the source release.

## 12. Git, Remotes, and Commit Conventions

### Remotes, secrets, and licensing

- `origin` → `<local_gitea_address>` (private Gitea)
- `github` → `git@github.com:YuanZhe-99/MyGo-MediaCore.git`

Determine workspace paths dynamically at runtime; never hardcode machine-specific paths in tracked
files.

- **Masking rule:** Always write the private `origin` URL literally as `<local_gitea_address>` in
  tracked files, commit messages, and reports. Never write the raw private hostname or port.
- **Never commit:** private hosts or ports, credentials, signing keys, TLS identities, user media or
  databases, machine-specific paths, `.dev/`, `build/`, `dist/`, `.github/owngoal/`, or fetched
  runtime binaries (`ffmpeg`, `ffprobe`, `aria2c`, `easytier-core`, `easytier-cli`).
- **Licensing:** MyGo-MediaCore is **AGPL-3.0-only** (`LICENSE`). Never copy code from incompatible
  licenses. Keep MIT (`MyGo`, `MyGo-UI`, `MyGo-Network`, `MyGo-Helper`), BSD-3-Clause, Apache-2.0,
  and separate external program notices accurate in `THIRD_PARTY_NOTICES.md` and
  `doc/*/third-party.md`.

### Agent co-author attribution

An agent that made a real, material contribution to a commit may add its own accurate
`Co-authored-by:` trailer. Attribution is strictly per commit: do not add an agent merely because
it reviewed, observed, or continued another agent's work, and never copy a trailer automatically
from an earlier commit. When multiple agents materially contributed to the same commit, include one
accurate trailer for each using the agent's actual documented identity — never invent a provider,
model, name, or email.
