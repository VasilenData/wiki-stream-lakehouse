// node --test web/revertjoin.test.mjs
// The browser join must give the same rows as the Spark stream-stream join on the recorded live runs,
// and must parse raw events exactly like src/wikistream/schema.py.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { fileURLToPath } from "node:url";

import { RevertJoin, editorType, epochSeconds, slimEdit, slimRevert } from "./revertjoin.mjs";

const root = fileURLToPath(new URL("..", import.meta.url));
const RUNS = ["docs/evidence/revert-join-2026-12-27", "docs/live/2026-12-29"];

function csv(path) {
  const [header, ...lines] = readFileSync(root + path, "utf8").trim().split("\n");
  const cols = header.split(",");
  return lines.map((l) => Object.fromEntries(l.split(",").map((v, i) => [cols[i], v])));
}

// Recorded inputs: the edits whose revision was later tagged, and every revert tag, from the Kafka archive.
function recorded(run) {
  const edits = csv(`${run}/candidate_edits.csv`).map((r) => ({
    kind: "edit",
    time: +r.event_ts,
    rec: { id: +r.rev_id, wiki: r.wiki, type: "edit", bot: r.bot === "1", user: "", title: "",
           bytes_delta: 0, event_ts: +r.event_ts, rev_id: +r.rev_id },
  }));
  const reverts = csv(`${run}/reverts.csv`).map((r) => ({
    kind: "revert",
    time: +r.tagged_ts,
    rec: { wiki: r.wiki, rev_id: +r.rev_id, rev_ts: +r.rev_ts, tagged_ts: +r.tagged_ts, title: "" },
  }));
  const spark = csv(`${run}/streaming_joined.csv`).map((r) => `${r.wiki}|${r.rev_id}|${r.seconds_to_revert}`);
  return { edits, reverts, spark: spark.sort() };
}

// Deterministic randomness, so a failure can be replayed.
function rng(seed) {
  let x = seed >>> 0;
  return () => ((x = (Math.imul(x ^ (x >>> 15), 0x2c1b3c6d) + 0x9e3779b9) >>> 0) / 2 ** 32);
}

function replay(events, opts = {}) {
  const rows = [];
  const invariant = [];
  const j = new RevertJoin({ onMatch: (m) => rows.push(`${m.wiki}|${m.rev_id}|${m.seconds_to_revert}`) });
  for (const ev of events) {
    if (ev.kind === "edit") j.addEdit(ev.rec);
    else j.addRevert(ev.rec);
    if (opts.checkState) {
      const wm = j.watermark;
      for (const e of j.edits.values()) if (e.event_ts + j.windowSeconds < wm) invariant.push(e);
      for (const r of j.reverts.values()) if (r.tagged_ts < wm) invariant.push(r);
    }
  }
  j.flush();
  return { rows: rows.sort(), stats: j.stats, invariant };
}

// In event-time order; an edit goes before a revert tag stamped in the same second.
const byTime = (a, b) => a.time - b.time || (a.kind === b.kind ? 0 : a.kind === "edit" ? -1 : 1);

for (const run of RUNS) {
  const day = run.slice(-10);

  test(`${day}: same rows as the Spark stream-stream join`, () => {
    const { edits, reverts, spark } = recorded(run);
    const { rows, stats, invariant } = replay([...edits, ...reverts].sort(byTime), { checkState: true });
    assert.ok(spark.length > 100, "the recorded run has joined rows");
    assert.deepEqual(rows, spark);
    assert.equal(stats.late_edits + stats.late_reverts, 0);
    assert.equal(invariant.length, 0, "state never holds a row the watermark has passed");
  });

  test(`${day}: same rows when events arrive up to 110 s out of order`, () => {
    const { edits, reverts, spark } = recorded(run);
    for (const seed of [1, 2, 3]) {
      const r = rng(seed);
      const events = [...edits, ...reverts].map((e) => ({ ...e, arrive: e.time + Math.floor(r() * 111) }));
      events.sort((a, b) => a.arrive - b.arrive || byTime(a, b));
      const { rows, stats } = replay(events);
      assert.deepEqual(rows, spark, `seed ${seed}`);
      assert.equal(stats.late_edits + stats.late_reverts, 0, `seed ${seed}`);
    }
  });

  test(`${day}: duplicates from a reconnect are dropped, not double counted`, () => {
    const { edits, reverts, spark } = recorded(run);
    const r = rng(7);
    const base = [...edits, ...reverts].map((e) => ({ ...e, arrive: e.time }));
    const dups = base.filter(() => r() < 0.1).map((e) => ({ ...e, arrive: e.arrive + Math.floor(r() * 101) }));
    const events = [...base, ...dups].sort((a, b) => a.arrive - b.arrive || byTime(a, b));
    const { rows, stats } = replay(events);
    assert.deepEqual(rows, spark);
    assert.equal(stats.duplicate_edits + stats.duplicate_reverts, dups.length);
  });

  test(`${day}: a revert tag later than the watermark is counted as late and not matched`, () => {
    const { edits, reverts, spark } = recorded(run);
    const [wiki, revId] = spark[Math.floor(spark.length / 2)].split("|");
    const target = reverts.find((e) => e.rec.wiki === wiki && e.rec.rev_id === +revId);
    const lastTime = Math.max(...reverts.map((e) => e.time));
    assert.ok(lastTime > target.time + 400, "events keep flowing after the delayed tag");
    const events = [...edits, ...reverts].map((e) => ({ ...e, arrive: e === target ? e.time + 400 : e.time }));
    events.sort((a, b) => a.arrive - b.arrive || byTime(a, b));
    const { rows, stats } = replay(events);
    assert.equal(stats.late_reverts, 1);
    assert.deepEqual(rows, spark.filter((k) => !k.startsWith(`${wiki}|${revId}|`)));
  });
}

test("window edges: 0 s and 1,800 s match, 1,801 s and a tag before the edit do not", () => {
  const got = [];
  const j = new RevertJoin({ onMatch: (m) => got.push(m.rev_id) });
  const edit = (rev, t) => j.addEdit({ id: rev, wiki: "enwiki", type: "edit", bot: false, user: "", title: "",
                                       bytes_delta: 0, event_ts: t, rev_id: rev });
  const tag = (rev, t) => j.addRevert({ wiki: "enwiki", rev_id: rev, rev_ts: t - 1, tagged_ts: t, title: "" });
  edit(1, 1000); edit(2, 1000); edit(3, 1000); edit(4, 1000);
  tag(1, 1000); tag(2, 2800); tag(3, 2801);
  tag(4, 999); // stamped before the edit: not a revert of it
  j.flush();
  assert.deepEqual(got.sort(), [1, 2]);
});

test("the slower stream holds the watermark back (Spark's default min policy)", () => {
  const got = [];
  const j = new RevertJoin({ onMatch: (m) => got.push(m.rev_id) });
  const edit = (id, t) => j.addEdit({ id, wiki: "enwiki", type: "edit", bot: false, user: "", title: "",
                                      bytes_delta: 0, event_ts: t, rev_id: id });
  const tag = (id, t) => j.addRevert({ wiki: "enwiki", rev_id: id, rev_ts: t - 5, tagged_ts: t, title: "" });
  tag(100, 1000); // revert tags are behind
  edit(1, 5000); // edits are ahead: on their own they would put the watermark at 4,880
  assert.equal(j.watermark, 880);
  assert.equal(edit(2, 1500), true, "an edit 3,500 s behind the newest edit is still on time");
  tag(2, 1600);
  assert.deepEqual(got, [2]);
  assert.equal(j.stats.late_edits, 0);
});

test("a tag that arrives before its edit still matches", () => {
  const got = [];
  const j = new RevertJoin({ onMatch: (m) => got.push(m.seconds_to_revert) });
  j.addRevert({ wiki: "dewiki", rev_id: 9, rev_ts: 500, tagged_ts: 560, title: "" });
  j.addEdit({ id: 77, wiki: "dewiki", type: "edit", bot: false, user: "", title: "", bytes_delta: 0, event_ts: 500,
              rev_id: 9 });
  assert.deepEqual(got, [60]);
});

test("closed windows give an unbiased revert rate", () => {
  const j = new RevertJoin();
  const edit = (id, t) => j.addEdit({ id, wiki: "enwiki", type: "edit", bot: false, user: "", title: "",
                                      bytes_delta: 0, event_ts: t, rev_id: id });
  const tag = (id, t) => j.addRevert({ wiki: "enwiki", rev_id: id, rev_ts: t - 5, tagged_ts: t, title: "" });
  for (let i = 1; i <= 10; i++) edit(i, 1000 + i);
  tag(3, 1100);
  edit(11, 3000); tag(99, 3000); // watermark 2880: windows of edits 1-10 are closed, edit 11's is open
  assert.equal(j.stats.edits_window_closed, 10);
  assert.equal(j.stats.matched_window_closed, 1);
  assert.equal(j.stateSize.edits, 1);
});

const cases = JSON.parse(readFileSync(root + "web/fixtures/parse_cases.json", "utf8"));

test("parses every shared edit case exactly like schema.slim()", () => {
  for (const c of cases.edits) assert.deepEqual(slimEdit(c.raw), c.expected, c.name);
});

test("parses every shared revert case exactly like schema.slim_revert()", () => {
  for (const c of cases.reverts) assert.deepEqual(slimRevert(c.raw), c.expected, c.name);
});

test("timestamps and editor types", () => {
  assert.equal(epochSeconds("2026-12-29T06:12:38.892Z"), 1798524758);
  assert.equal(epochSeconds("2026-12-29T06:12:38+00:00"), null);
  assert.equal(editorType({ bot: true, user: "SomeBot" }), "bot");
  assert.equal(editorType({ user: "~2026-12345-6" }), "temporary account");
  assert.equal(editorType({ user: "203.0.113.7" }), "IP address");
  assert.equal(editorType({ user: "2001:db8::1" }), "IP address");
  assert.equal(editorType({ user: "Example" }), "registered");
});
