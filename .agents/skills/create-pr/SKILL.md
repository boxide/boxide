---
name: create-pr
description: Prepare or update boxide pull requests with source-backed Protobuf/RBEP wire, Rust crate, and TypeScript/N-API public API disclosures, before-and-after usage, and migration notes. Also use for retrospective API audits of specified PRs or revisions.
---

# Create PR

<!--
Source: https://github.com/moeru-ai/auv/blob/a5ef6130b19082a3d8d511415a5c1b4bb37832b3/.agents/skills/create-pr/SKILL.md#L1-L140
Reference: https://github.com/moeru-ai/auv/tree/a5ef6130b19082a3d8d511415a5c1b4bb37832b3/.agents/skills/create-pr
Adapted for boxide's layers (RBEP v1 Protobuf schemas, Rust crates, N-API bridge, and TypeScript packages), evidence levels, and proportional disclosures.
The source is Apache-2.0 licensed; see LICENSE in this directory, copied from
https://github.com/moeru-ai/auv/blob/a5ef6130b19082a3d8d511415a5c1b4bb37832b3/LICENSE#L1-L201.
-->

Make the PR useful to reviewers and callers. Explain the final behavior, show exact calling changes, and link the source that supports them. Follow `AGENTS.md`, `docs/fs-architecture.md` (when touching `boxide-fs`), and any PR template.

## Establish the comparison

- Identify the repository, PR or branch, base, and head. Record resolved commit SHAs in the disclosure. Use the actual PR diff, not every change since `main`.
- For an open PR, compare its merge base with its head. For a merged or historical change, identify the reviewed or landed revision range and state which one you used. Read historical behavior at those revisions. A commit alone proves neither merge nor release; say "head revision" until that status is verified.
- For stacked PRs, separate changes introduced here from changes inherited from the base. State dependencies and merge order. Recheck the base after an upstream merge; separate PR URLs do not prove independence.
- Start with changed files, then inspect definitions, exports, and real callers at both revisions with `git show`, `git diff`, and targeted `rg` searches. PR prose and commit messages are context, not proof of an API contract.

## Inspect caller-visible changes

Trace changed contracts through the layers that expose them: `proto/rbep/v1/` schemas, generated Rust (`boxide-proto`) and TypeScript (`@boxide/protocol-rbep`) wire types, session framing and flow control (`boxide-rbep`, `@boxide/protocol-rbep`), process/PTY hosting (`boxide-exec`, `@boxide/remote-exec`), filesystem server/client & FUSE3 (`boxide-fs`, `@boxide/remote-fs`), the N-API contract (`crates/boxide-napi/src/lib.rs` ↔ `js/packages/remote-fs/src/native.ts`), and the umbrella SDK (`boxide-js`). Inspect only relevant layers.

Resolve these surfaces explicitly, including when unchanged:

- **Protobuf / RBEP wire protocol:** inspect `proto/rbep/v1/` schemas, generated bindings, framing/credit rules, capability flags, and server/client handlers. Show changed messages, fields, enums, capabilities, and runtime behavior, including field numbers and compatibility implications. If unchanged, say **No Protobuf or RBEP wire changes**. Generated bindings are evidence, not files to edit by hand.
- **Rust & TypeScript / N-API public API:** inspect exported Rust types/methods/errors (`boxide-rbep`, `boxide-exec`, `boxide-fs`, `boxide-napi`) and exported JS/TS packages (`@boxide/protocol-rbep`, `@boxide/remote-exec`, `@boxide/remote-fs`, `boxide-js`), including 1-for-1 N-API binding signatures and advertised capabilities. If unchanged, say **No public API changes**.

Classify findings as added, removed, changed, or internal-only. Cover exported functions, methods, types, fields, variants, and re-exports; accepted inputs, defaults, return values, errors, and serialization; and security, confinement, capability, or lifecycle changes that affect existing calls. Report removals explicitly, including when none were found in the inspected public surfaces.

Check these distinctions before describing migration:

- A new path or re-export does not remove an old path that still exists.
- A `pub(crate)` helper rename is not a public API break.
- A new public type does not prove a method accepts it. Inspect parameter types and real callers; do not describe a planned API as implemented.
- Source compatibility, wire compatibility, and runtime behavior differ. A defaulted wire field can break Rust struct literals. An older peer can ignore a new field without implementing its behavior.
- An unchanged signature can still require migration when defaults, errors, return semantics, security enforcement, or supported platforms change.
- Compilation does not prove runtime behavior across macOS, Linux (including FUSE3), and Windows. Distinguish unit tests from live platform verification.

## Write the disclosure

Lead with the concrete problem and resulting behavior. Use an English Conventional Commit title with the relevant scope (e.g., `fix(fs): ...`, `feat(rbep): ...`); primarily documentation changes use `docs: ...`. Write clear, simple English unless the user requests another language.

For caller-visible changes, include **Protobuf / RBEP wire changes** and **Public API changes** sections. Show verified before/after calls or wire shapes in a table:

| Surface / change | Before | After | Caller action |
|---|---|---|---|
| Changed API or wire shape | Exact old call or shape | Exact new call or shape | Required edit or optional adoption |

Replace the example row with findings. Use `Not available` for a new entry point and name replacements for removals. Put longer code examples below the table, with receiver types or setup if needed. Label partial snippets and placeholders, and do not imply they were executed.

Add only migration details that matter:

- Distinguish required edits from optional adoption. Preserve platform-specific setup and meaningful behavior differences even when call syntax is unchanged.
- Name peer/version requirements only when supported by source. Do not invent released versions or compatibility negotiation.
- Link each group of claims to commit-pinned definitions, callers, tests, or durable docs. Include both revisions for removals and signature changes. Offline drafts may use revision/path references; use permalinks when publishing. Keep private data out of prose and examples.
- Name the evidence level and tested revision for capability claims. Separate source inspection, compilation, automated tests (`cargo test`, `pnpm test:js`), live platform tests (e.g., `/dev/fuse`), and pending CI. Give commands and outcomes.

Keep the body proportional. For a small docs-only or internal-only change, use a short impact statement, **No Protobuf or RBEP wire changes**, **No public API changes**, and relevant validation. Do not add empty tables or a list of untouched methods. For a retrospective audit, use the historical range without creating or editing a PR unless requested.

## Deliver within the requested scope

Compare the final diff with the disclosure. Replace obsolete rows when scope changes, and verify explicit wire and API statements against source. Use a structured body argument or `gh ... --body-file` to preserve code and newlines. Read a published body back to confirm the intended text.

Follow existing user authorization for PR creation or updates. A draft or audit request alone does not authorize publication, merging, or changes to other PRs. When publication is already requested, prepare and publish without another confirmation. Keep unrelated working-tree changes out of the PR. Concise results and source links are enough; do not require committed raw logs, screenshots, or temporary probe scripts unless the task asks for them.
