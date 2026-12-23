# Maintaining MyGo-MediaCore

## Reading order

Read `doc/en-us/README.md`, `architecture.md`, `functions/INDEX.md` and the relevant concept pages first. Then read declaration comments and verify behavior in source. Follow `.agents/skills/mygo-maintenance` for MyGo changes.

## Workflow

Fetch all remotes and check for divergence before editing. Check the stable Go release and the latest upstream MyGo tag. Plan nontrivial work in `PLAN.md` and remove finished items. Preserve unrelated work. Add a failing regression test before a fix. Verify the narrow case, then the full gate. Report evidence, gaps, versions and masked remotes in English and Chinese. Never release, tag or push without explicit confirmation.

## Function Explanation Layer

Write a purpose sentence on every type, function and method. For nontrivial declarations add concise `Inputs:`, `Returns:`, `Side effects:` and `Notes:` lines where relevant. Keep comments current. Document changes in the same changeset, including the function index. Mirror `doc/en-us` in `doc/zh-cn` with matching files, heading levels, table rows and fenced code. Update the translation glossary for new terms.

## Behavior contract

The host owns naming, matching, localization, storage conventions and platform permissions. Preserve persisted identifiers. Use authenticated peers where pairing grants streaming, downloads, personal-data sync and remote AV1 worker assistance across regular local libraries (excluding internal offline caches), while symmetric file sync requires explicit two-sided acceptance. Exclude provider-specific code and data. Use only public import paths for consumers. Obtain confirmation before changing a behavior contract. License is AGPL-3.0-only. Record upstream notices and preserve license boundaries.

## Working with MyGo-UI

Use `github.com/YuanZhe-99/MyGo-UI/reactive` in `mediagui` for window-local state. Follow
`mediagui/tasks.go` and pass the host's `reactive.ScrollRegistry` to `TaskLog` with a stable task ID.
Keep labels, colors, navigation and window lifetime with the host. Keep storage, transfers and the
headless node independent of UI packages. Read the resolved module's `doc/en-us/architecture.md`
and `doc/en-us/functions/INDEX.md` before adding a reusable control.

Use an external `go.work` for joint development. Fix shared controls in their own repository.
With release authorization, publish UI on both remotes and verify branch and tag CI first. For an
upgrade set `GOWORK=off`, clear `GOFLAGS`, replace `vX.Y.Z` with the published tag in
`go get github.com/YuanZhe-99/MyGo-UI@vX.Y.Z`, then run `go mod tidy`. Review `go.mod`, `go.sum`
and the MIT notice. Confirm the replacement is `<nil>` before running the full checks below.

```sh
export GOWORK=off GOFLAGS=
go mod download
go mod verify
go list -m -f '{{.Path}} {{.Version}} {{.Dir}} {{.Replace}}' github.com/YuanZhe-99/MyGo-UI
go test -mod=readonly -count=1 ./mediagui ./guard
```

## Verification

```sh
gofmt -l .
go vet ./...
go test ./...
go test -race -timeout=45m ./...
CGO_ENABLED=0 go test ./...
go run ./tools/checkdocs
go tool mygo vet .
```

Use a supported CGO target for race checks. Applications with catalogs also run `go tool mygo i18n check -generated`. Inspect UI output and verify native behavior on relevant targets. State what was actually run.

## Remotes and privacy

`origin` is `<local_gitea_address>` and `github` is `git@github.com:YuanZhe-99/MyGo-MediaCore.git`. Only use that placeholder for private addresses. Never write private hosts, ports, credentials, keys, user data, machine paths or fetched binaries into tracked files or commit messages.
