# AGENTS.md — Gamerz

Desktop app (Tauri 2, macOS Intel DMG via GitHub Actions) that
bridges Muse to Roblox Studio: token-protected local HTTP bridge
(port 8765, localhost + tailnet address only) forwards MCP JSON-RPC
to the StudioMCP binary bundled with Roblox Studio
(`/Applications/RobloxStudio.app/Contents/MacOS/StudioMCP`, stdio).
UI is informal Indonesian; code/comments/docs (except README) are
English. Separate app from Z Deck — never overwrite it; bundle id
`app.gamerz.desktop`. Owner decision 2026-12-24: app name stays plain **Gamerz**
(productName, no number suffix) and updates overwrite the old app
in Applications; same bundle id so the token/data carry over,
same port 8765 so the old app must be closed before installing.

## Locked decisions

- **Token never travels through chat.** Muse reaches the bridge
  over Tailscale; `tailscale serve` exposes it as HTTPS on the
  MagicDNS name so the token can be entered through a secure
  custom-connector page. The UI says this explicitly; do not add a
  "send token" flow.
- **Accepted sockets must be forced blocking:** the listener is
  non-blocking for the accept loop and on macOS an accepted socket
  can inherit that; a Tailscale request whose bytes have not arrived
  yet then reads WouldBlock and the connection closes empty
  (0.1.1 symptom: bridge answered once, then empty). Set
  `set_nonblocking(false)` on accept and in `handle_conn`, and retry
  WouldBlock reads instead of closing.
- **Tailscale CLI needs `TAILSCALE_BE_CLI=1`:** the macOS app
  binary picks GUI vs CLI from environment (SHLVL/TERM/PS1); from
  a GUI app it launches a second GUI instance ("failed to start
  another instance already running"), so `status --json` returns
  nothing (MagicDNS undetected) and `serve` never runs. Set the
  env on every tailscale invocation.
- **Serve is automatic:** startup + watcher run
  `tailscale serve --bg http://127.0.0.1:8765` (with timeout) and
  verify via `serve status --json`; the owner never runs terminal
  commands. Watcher anti-flapping: transient empty tailnet
  detection never drops a bound tailnet listener; self-probe
  `GET /health` on every bound address, restart after 2 failures.
- **Bind narrow:** localhost + detected tailnet IPs (100.64.0.0/10)
  only, never 0.0.0.0. `/mcp` always requires the token
  (Bearer or X-API-Key); `/` and `/health` are minimal and
  tokenless. Accept threads stop on generation change only —
  never gate them on a flag set after spawn (0.1.0 bug: listener
  threads could exit immediately while the UI claimed the tailnet
  address was bound, so Tailscale connections got empty replies).
  A watcher rebinds when the tailnet address appears/changes or
  a bind failed; partial-bind failures surface as a UI warning,
  and "ready" requires the tailnet address actually bound.
- **Secrets:** token file 0600 in app data; token never reaches
  logs or the activity feed; activity shows method/tool name only,
  never script bodies or arguments.
- **Honest status:** "MCP active" cannot be read from Studio
  directly — it is proven only by a successful Tes StudioMCP /
  request. Checklist states must not claim more than detection
  proves. Never claim a DMG exists before CI publishes it.
- Builds happen in GitHub Actions (`build-macos.yml`, x64 DMG, no
  secrets); the owner runs no npm locally. Icons are generated in
  CI from base64 (`scripts/make-icon.mjs`); repo stays text-only.

## Verify before calling anything done

```bash
node --check src/main.js
node --check scripts/make-icon.mjs
cargo fmt --manifest-path src-tauri/Cargo.toml --check
cargo clippy --manifest-path src-tauri/Cargo.toml --all-targets -- -D warnings
cargo test --manifest-path src-tauri/Cargo.toml
```

Real StudioMCP answers, Tailscale connection, and Muse entering
from outside can only be proven on the owner's Mac. Report exactly
what is proven vs not.
- CI note: build-2 (2026-12-23) never acquired a macOS runner
  ("job was not acquired by Runner of type hosted"); retrigger
  with a new push instead of assuming a code failure.

- CI note: build-4 (2026-12-23) also never published a release
  after ~18 minutes (runner queue); retriggered with a new push.

- CI note: builds 4-6 (2026-12-23) did not publish releases
  (macOS runner queue); retriggered again.

- CI note: build retriggered 2026-12-24 at owner's request after
  builds 4-6 published no release (macOS runner queue).
