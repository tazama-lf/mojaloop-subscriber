# CLAUDE.md — cch-mla

Working rules for any session in this repository.

## Start here

Read [docs/knowledge-base-stories/strategy.md](docs/knowledge-base-stories/strategy.md) first. It maps every document, gives a reading route per task, and records the precedence rules. Follow its routing table rather than reading the whole documentation set.

The three knowledge-base documents:

| Document | Authority for |
| --- | --- |
| `docs/knowledge-base-stories/strategy.md` | The index, the reading routes, precedence |
| `docs/knowledge-base-stories/core-knowledge.md` | **What** the system must do — consolidated from the four user-story documents |
| `docs/knowledge-base-stories/engineering-rules.md` | **How** we build it — binding engineering policy |

`docs/user stories/` holds the four source user-story documents. They remain the requirements authority; `core-knowledge.md` is a synthesis of them, not a replacement.

## The indexing rule

**Every document added to `cch-mla/docs` must be registered in `strategy.md` §2 in the same commit that creates it — never later.**

The entry must state:

1. The filename, bolded, as it appears on disk.
2. What it contributes that nothing else does — its distinct significance, not a restatement of its title.
3. Which sections a reader is most likely to need, when the document is long enough that reading it end to end is wasteful.
4. Its approximate length, so a reader can budget context.

Then add it to `strategy.md` §3's routing table against whatever task it serves. A document nobody is routed to is a document nobody reads.

The same applies to `docs/user stories/`: a new source document is registered in `strategy.md` §2.2, with its epic/story range and its review findings, in the commit that adds it. When a new source document arrives, `core-knowledge.md` is cross-referenced against it rather than assumed to already reflect it.

## Engineering policy

`docs/knowledge-base-stories/engineering-rules.md` is binding. Read it once in full before writing code. Its ten non-negotiables (§1), the anti-pattern list (§14), and the live-verification rule (§11) apply to every change.

Three that come up constantly:

- **Prove it live.** A design is a hypothesis until it has been run. Never present unit-tested work as verified, and say plainly when something could not be verified.
- **95% Jest coverage, zero lint errors.** Coverage is a floor, not the goal — every table row, failure path and race gets its own test.
- **SOLID, calibrated.** A pattern earns its place by removing pain that exists in this codebase today. Decouple I/O and policy; do not decouple the ISO field mappings from their builders.

## Documentation register

- Documents state facts directly. No revision history in prose — no "earlier drafts said…", no "this was changed from…".
- When a design decision changes, the document changes with the code, in the same commit.
- Where `core-knowledge.md` disagrees with a source story document, the story document wins and `core-knowledge.md` is corrected.
