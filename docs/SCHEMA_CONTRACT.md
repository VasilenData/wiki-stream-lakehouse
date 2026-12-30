# Upstream contract and the tags stream migration

## Why

The revert half of this pipeline depends on one upstream feed: MediaWiki's revision tags-change events. On 30 November 2026 Wikimedia marked the schema behind `mediawiki.revision-tags-change` as deprecated, "in favour of `jsonschema/mediawiki/revision/tags_change`" ([DEPRECATED.md](https://schema.wikimedia.org/repositories/primary/jsonschema/mediawiki/revision/tags-change/DEPRECATED.md)). The replacement stream, `mediawiki.revision_tags_change.v1`, carries the same facts in a different shape:

| Fact | Legacy `tags-change/1.0.0` | `tags_change/1.0.0` (v1 stream) |
|---|---|---|
| Wiki | `database` | `wiki_id` |
| Reverted revision | `rev_id` | `revision.rev_id` |
| When it was saved | `rev_timestamp` | `revision.rev_dt` |
| Page title | `page_title` | `page.page_title` |
| Tags now / before | lists of names | lists of `{"tag_name", "tag_id", "params"}` objects |
| Unknown fields | allowed | refused (`additionalProperties: false`) |

The legacy stream still worked on 30 December 2026. It was the pipeline's only source of revert tags, and nothing in the pipeline would have noticed if it stopped.

## What changed (30 December 2026)

1. **Both shapes parse to the same record.** `slim_revert()` reads `$schema` and picks the parser; the browser monitor's JavaScript copy does the same. 16 new shared parse cases cover the v1 shape (accepted, already reverted, tags as plain strings, missing revision, legacy fields under the v1 schema and more). Python and JavaScript must return the same record for each.
2. **Parity before the switch.** `python -m wikistream.parity` recorded both streams over the same minutes and matched the reverts each produced (result below).
3. **The producer, the daily run and the live monitor now read the v1 stream.** `--stream reverts-legacy` keeps the old one for comparison runs.
4. **A pinned upstream contract.** The official JSON Schemas for the event versions the pipeline reads are pinned in [src/wikistream/schemas/](../src/wikistream/schemas/), with the source URL and SHA-256 of each published file. The producer checks every raw event against the pinned schema its `$schema` names and writes the counts to its stats: events per version, events that break their schema, and versions that are not pinned. It observes and never drops: `slim()` and `slim_revert()` still decide what is published, so a new optional field upstream cannot stop the pipeline. Errors are recorded by JSON path and rule only, never by value, so no user name reaches the stats.
5. **Daily drift check.** The daily run also asks Wikimedia's schema repository for new versions, deprecations and edits to the pinned files (`python -m wikistream.contract upstream`), and writes `upstream_schemas.json` into that day's evidence folder. [history.csv](live/history.csv) gains a `schema_breaks` column: events that broke their pinned schema or named an unpinned version. It is blank for runs before this change.

## Parity run

Both streams were recorded side by side for 15 minutes on 30 December 2026, 18:36 to 18:51 UTC (Wikimedia closes each connection after 15 minutes). Tags that arrived in the first or last 2 minutes were left out, because one stream may have delivered them a moment before the other. Inside the remaining 11 minutes ([evidence](evidence/tags-stream-migration-2026-12-30/)):

| | Legacy stream | v1 stream |
|---|---:|---:|
| Tag events received | 21,807 | 21,799 |
| Events carrying `mw-reverted` | 803 | 803 |
| New reverts in the window | 615 | 615 |

- **615 of 615 matched** on `(wiki, rev_id)`, with 0 on one stream only and 0 duplicates.
- The save time and title agree for all 615. The tag time differs by at most 1 second.
- **All 82,933 events conform to their pinned schema:** 21,807 legacy tag events, 21,799 v1 tag events and 39,327 recent-change events, 0 breaks and 0 unpinned versions.

The stored copies keep only the fields `slim_revert()` reads plus each event's Kafka partition and offset; performer and comment fields are never written. A test checks that every shared parse case gives the same record from its stored copy as from the full event. `python -m wikistream.parity compare --dir docs/evidence/tags-stream-migration-2026-12-30` recomputes the result from the committed files.

## Tests

- `tests/test_contract.py` (15): pinned files load under their own `$id`; conforming events of both streams pass; broken events are counted by path and rule; values never reach the stats; unpinned versions and wrong families are flagged; the contract never changes what is published; the upstream check reports new versions, deprecations and edited files.
- `tests/test_parity.py` (50): matching, the edge trim, one-sided reverts, a changed save time, a schema break, an empty capture, and every shared parse case through its stored copy.
- A mutation check seeded 10 faults (the v1 prior-tag check, the v1 save-time field, the `$schema` dispatch, the same two in JavaScript, the contract ignoring errors, the missing-field name, the parity edge trim, the parity save-time check, the producer skipping the contract). Each one fails at least one test.

## Limits

- The contract checks structure, not formats: JSON Schema `format` keywords such as `date-time` are not enforced.
- Parity covers one capture window. Both streams come from the same MediaWiki hook, so a long run is not expected to differ, but this run does not prove that.
- Recent-change schema `1.0.1` allows a numeric `type`. The stream still sends `1.0.0` strings; if `1.0.1` events arrive, the contract counts them by version, and `slim()` refuses numeric types until that is handled.
