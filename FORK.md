# Custom Hermes runtime

This fork's runnable branch is `custom/jev-runtime`. Core changes are committed directly
to the source; installing this branch does not require applying external patch files.
`main` mirrors this runtime. Track stock releases through the `upstream` remote.

The current base is stable **v1.0.2**, commit
`750c82d8c6ea29fe0d431cd71d4baef86692eb64`. The prior runtime was
`52b07b2304ae60621943bfe7456849db52c62ffc` on v0.23.2.

## Carried changes

1. **Optional ingress policies**, commit `abf9fb5427991bc7123ae7597c34a4f4b0f55bba`.
   This integrates the gateway policy originally distributed by
   [hermes-jev-reply-gate](https://github.com/doronfeldman/hermes-jev-reply-gate).
   The host API is generic; the reply-gate plugin remains a separately installed plugin.
   See [ingress policy documentation](apps/docs/content/en/developer-guide/plugins/ingress-policies.md).
2. **Opt-in cron Smart approvals**, originally commit
   `485c9b9f1669b7327714d3fc51277367c7ae9933`. `approvals.cron_mode: smart` reuses the existing
   approval-model provider and policy, including the separate `jev-approvals` plugin.
   Only APPROVE permits an assessed operation. DENY, ESCALATE and provider failures
   block without waiting for a person. See [security documentation](apps/docs/content/en/user-guide/security.md).

No production configuration or policy is included in this repository. Installing this
code alone does not enable cron Smart approval: the default remains `deny`. Enable it
only in the intended profile, preserving that profile's existing provider/model and policy.
Command approval is not permission to unsubscribe a user or modify their email; the
workflow must still obtain explicit consent for the exact unsubscribe/archive action.

## v1.0.2 integration

- Gateway observations use the profile’s message repository. SQLite checks ownership,
  transcript write guards, and duplicate platform IDs inside a single transaction.
  Pending approval and clarification prompts bypass the optional policy.
- Cron Smart runs through the shared `approval.gate` command guards. A stacked
  single-query denial blocks the request. Detected remote repository writes and
  human-only actions require an operator. Approved Python cells run in fresh processes.
- The fork keeps the managed Python 3.14.10, uv 0.13.6 and certifi 2026.10.23 pins.
- Config migration 57 removes the old 250-iteration delegation default. Restore the
  numeric limit after migration on profiles that should retain it.

## v0.23.2 integration

- The ingress hook is registered through the release's plugin context. Telegram retains
  shared-session command attribution and uses the message's resolved sender for admission.
- Unattended Smart review respects upstream human-only decisions. Approved Python cells
  run in a fresh process and retain the release's scoped tool routing and output handling.
- The fork retains its Python 3.14.10, uv 0.13.6 and certifi 2026.10.23 pins and adopts
  the release's OpenAI SDK 2.54.0.

## Stable integration notes (2026-10-27)

- Ingress policy settlement stays before upstream busy/burst admission. Recovery uses
  upstream replay, quarantine and holdback handling, extended with ingress arrival ordering.
- Cron Smart follows upstream dangerous-command detection and unconditional safety floors.
  Upstream removed Tirith; this fork does not restore its scanner or obsolete tests.
  Smart assessments still ignore reusable grants, require a strict APPROVE verdict,
  bound provider latency, and execute approved Python in a fresh process.
- Upstream approval reasoning configuration and the new plugin admission hook are retained.
- Managed tool pins are Python 3.14.9, uv 0.13.5 and Node 26.12.1. The Python lock pins
  certifi 2026.10.19. Upstream now uses a three-day Python dependency quarantine with
  a CA-trust exception for certifi; no local lock override is required.

## Updating and migration

Keep custom runtime deployments on `custom/jev-runtime`. Bring upstream changes into a
review branch, resolve conflicts once in source, run the relevant tests, and then advance
the custom branch. Blindly replacing the custom branch with upstream `main` discards the
custom behavior. An upstream merge can still require maintenance; the fork makes the
changes versioned and reviewable rather than reapplied by a plugin installer.

Migration is a separate operational step: record the installed revision and profile
configuration, select the fork's custom branch in the existing installation/update
mechanism, verify the reply-gate and approval-provider plugins, then enable cron Smart
only in the intended profile. Retain the previous revision and configuration for rollback.
Do not apply the old ingress patch on top of this branch; its source is already present.

After migration, run the actual newsletter job and verify real Gmail retrieval plus
persisted scan state. Scheduler `last_status: ok` alone is not proof that the scan worked.
An unsubscribe/archive end-to-end test requires explicit consent for its exact message.

## Focused verification

Use the repository's canonical `scripts/run_tests.sh` runner with its managed test
environment. The new regression files are `tests/tools/test_cron_smart.py` and
`tests/tools/test_cron_smart_execution.py`; they include real profile switching, tool
dispatch and child processes. Provider outcomes are simulated, so these tests do not
claim live JEV or Gmail connectivity. Also run existing approval, code-kernel, terminal
batch and ingress-policy suites when advancing the runtime branch.


### v0.22.5 review verification

On macOS arm64 with PM-managed Python 3.14.9:

- Fork tests: 57 passed; the initially skipped Telegram module then passed both
  tests after provisioning the `telegram` test extra through PM.
- Approval, code kernel, terminal batch, profile, ingress and spool regression
  selection: 669 passed, 7 platform/dependency skips across 38 files.
- Native Telegram, burst admission, cron profile isolation, TLS and PM selection:
  157 passed, 1 skipped, 1 failed. The failure is upstream's
  `test_only_pre_handoff_failure_reopens_admission[error_before_entry-cancel]`;
  the identical failure reproduces from an untouched archive of stable v0.22.5.
  This is a known baseline limitation, not a passing full-suite claim.
- Independent custom-diff review found no merge-specific defects. The custom diff
  against stable passes `git diff --check`.

These are local regression results. Linux qualification, installed plugin checks
and operational deployment verification remain separate rollout gates.
