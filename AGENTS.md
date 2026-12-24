# Working in RelayHistory

## Ownership and gates

- RelayHistory owns all harness acquisition, parsing, identity and evidence storage. Burn consumes `ai-hist` through `SessionStore` and owns pricing and analytics. Keep those policies downstream.
- `SessionStore` runs in each caller's process. Preserve its shared schema, migrations, transaction boundaries, locks, WAL handling and recovery.
- For sourcing changes, read the [contract](docs/sourcing-contract.md) and [ownership decision](docs/decisions/2026-09-19-relayhistory-owns-session-sourcing.md). Update the capture matrix and fixtures with provider changes. Edit [provider descriptors](providers/history-sources/) and run `npm run providers:generate` for generated entries.
- Public Rust API changes require updating `crates/ai-hist/public-api.txt` via `scripts/check-public-api.mjs` and adding a Rust API changelog entry. Published packages share one version. The unpublished Rust CLI (0.2.0) and object-store plugin (0.1.0) version independently. Pending release severity only rises. Follow [releasing](docs/releasing.md) and the [agent reference](docs/agent-reference.md).
- Never raise rust-oleum ceilings. Investigate `burn-contract-drift` failures against the base branch and consumer evidence, including ledger identity. Never bypass the check.

## Validation

### Rust workspace

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --all-features
```

Plugin crates are outside the workspace. Run their direct suites when touched.

### TypeScript SDK

Build the local native addon first. Run these commands from the repository root.

```sh
npm --prefix crates/ai-hist-napi ci
npm --prefix crates/ai-hist-napi run build:debug
npm --prefix sdk-ts ci
npm --prefix sdk-ts run typecheck
npm --prefix sdk-ts test
```

Every directory with a `package-lock.json` sets `ignore-scripts=true` in its `.npmrc`. `npm ci` there does not build anything, and `prepare`, `prepublishOnly` and `pre*`/`post*` hooks never run. Call each build step explicitly, including `npm --prefix sdk-ts run build` before building `plugins/provider-sources/sdk`.

Check provider output with `npm run providers:check`. Run `npm --prefix agent test` for the layered agent.

## Coordination

- Act autonomously on routine work. Preserve explicit production, release and credential approvals.
- For shared contracts, dependencies or overlapping work, consult the repo map and related docs where available, check Agent Relay summaries and coordinate with owning agents.
- Seek guidance from engineering leads, the assigning agent or the layered owner on Agent Relay. Only pressing or blocking questions go to CODEOWNERS (`khaliq-gant` or `will-washburn`).

## Pull requests

- Open ready for review by default. When merging needs Khaliq's OK, use `merge-train:hold` instead of draft status.
- Immediately subscribe to PR feedback through [Agent Relay](https://github.com/AgentWorkforce/skills/blob/main/skills/subscribing-relay-webhooks-and-writebacks/SKILL.md) and verify subscription readiness.
- Evaluate every finding, address applicable feedback and explain declined changes in-thread. Resolve feedback and conflicts before declaring readiness. Then alert CODEOWNERS and the assigning agent on Agent Relay.
- For a stale PR blocking the task, coordinate with its authoring agent on Agent Relay. If unavailable, escalate to CODEOWNERS or the layered owner.
