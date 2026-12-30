// The revert join from src/wikistream/job.py, in plain JavaScript, so a browser can run it on the live
// Wikimedia streams. Same rules as the Spark job:
//
// * Edits come from `recentchange`, revert tags from `mediawiki.revision_tags_change.v1`, parsed exactly like
//   schema.slim() and schema.slim_revert() (web/fixtures/parse_cases.json holds the shared cases).
// * An edit and a revert tag match when wiki and rev_id are equal and the tag arrives no earlier than the edit
//   and at most `windowSeconds` (30 minutes) after it.
// * Each input has a watermark: the latest event time seen minus `lateSeconds` (2 minutes). As in Spark, the
//   join uses the minimum of the two. A row older than the watermark is late: it is counted and dropped.
// * Duplicates are dropped on (wiki, id) for edits and (wiki, rev_id) for tags, for as long as a duplicate
//   could still arrive on time (Spark's dropDuplicatesWithinWatermark).
// * State is bounded by the rule, not by luck: an edit is evicted once the watermark passes
//   event_ts + windowSeconds, a tag once the watermark passes tagged_ts.
//
// One difference: Spark advances the watermark once per micro-batch, this advances it on every event, so it is
// at least as strict about late rows. web/revertjoin.test.mjs replays the recorded Spark runs and checks that
// both give the same rows.

const REVERTED_TAG = "mw-reverted";
const MAX_ID = 2 ** 63;

const isId = (v) => typeof v === "number" && Number.isInteger(v) && v > 0 && v < MAX_ID;
const isObj = (v) => v !== null && typeof v === "object" && !Array.isArray(v);
// Python truthiness, for the `x or default` idioms in schema.py: empty lists and dicts are false there.
const truthy = (v) => (Array.isArray(v) ? v.length > 0 : isObj(v) ? Object.keys(v).length > 0 : Boolean(v));
const or = (v, d) => (truthy(v) ? v : d);
// str() of a JSON scalar, as Python prints it.
const pyStr = (v) => (v === null ? "None" : v === true ? "True" : v === false ? "False" : String(v));
// Python slices strings by code point, JavaScript by UTF-16 unit; titles can hold emoji.
const head = (text, n) => {
  const cps = Array.from(text);
  return cps.length > n ? cps.slice(0, n).join("") : text;
};
// int() of a JSON value, or NaN where Python would raise.
const pyInt = (v) => {
  if (typeof v === "boolean") return v ? 1 : 0;
  if (typeof v === "number") return Number.isFinite(v) ? Math.trunc(v) : NaN;
  if (typeof v === "string" && /^\s*[-+]?\d+\s*$/.test(v)) return parseInt(v, 10);
  return NaN;
};
const nonEmpty = (v) => typeof v === "string" && v.trim() !== "";

/** schema.slim(): reduce a recentchange event to the fields the pipeline uses, or null. */
export function slimEdit(raw) {
  if (!isObj(raw)) return null;
  if (!nonEmpty(raw.wiki) || !nonEmpty(raw.type)) return null;
  if (!isId(raw.id) || !isId(raw.timestamp)) return null;
  if (raw.length !== undefined && raw.length !== null && !isObj(raw.length)) return null;
  const len = or(raw.length, {});
  const delta = pyInt(or(len.new, 0)) - pyInt(or(len.old, 0));
  if (Number.isNaN(delta)) return null;
  const rev = raw.revision;
  return {
    id: raw.id,
    wiki: raw.wiki,
    type: raw.type,
    bot: truthy(raw.bot === undefined ? false : raw.bot),
    user: raw.user === undefined ? "" : pyStr(raw.user),
    title: head(raw.title === undefined ? "" : pyStr(raw.title), 300),
    bytes_delta: delta,
    event_ts: raw.timestamp,
    rev_id: isObj(rev) && isId(rev.new) ? rev.new : null,
  };
}

const ISO_Z = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{3}|\.\d{6})?Z$/;

/** schema._epoch_seconds(): an ISO-8601 UTC timestamp ending in Z, to whole epoch seconds. */
export function epochSeconds(text) {
  if (typeof text !== "string" || !ISO_Z.test(text)) return null;
  const ms = Date.parse(text.length > 24 ? text.slice(0, 23) + "Z" : text);
  return Number.isNaN(ms) ? null : Math.floor(ms / 1000);
}

const TAGS_CHANGE_V1 = "/mediawiki/revision/tags_change/";

/** schema._revert_record(): the checks and record both tag-event shapes share. */
function revertRecord(wiki, revId, saved, meta, title) {
  if (!nonEmpty(wiki) || !isId(revId)) return null;
  const revTs = epochSeconds(saved);
  const taggedTs = isObj(meta) ? epochSeconds(meta.dt) : null;
  if (revTs === null || taggedTs === null || taggedTs < revTs) return null;
  return { wiki, rev_id: revId, rev_ts: revTs, tagged_ts: taggedTs, title: head(title === undefined ? "" : pyStr(title), 300) };
}

const tagNames = (tags) => new Set(tags.filter(isObj).map((t) => t.tag_name));

/** schema._slim_revert_v1(): `mediawiki.revision_tags_change.v1`, tags as objects, facts under revision and page. */
function slimRevertV1(raw) {
  const tags = raw.tags;
  const prior = or(raw.prior_state, {});
  if (!Array.isArray(tags) || !isObj(prior)) return null;
  const priorTags = or(prior.tags, []);
  if (!Array.isArray(priorTags)) return null;
  if (!tagNames(tags).has(REVERTED_TAG) || tagNames(priorTags).has(REVERTED_TAG)) return null;
  const revision = raw.revision;
  const page = or(raw.page, {});
  if (!isObj(revision) || !isObj(page)) return null;
  return revertRecord(raw.wiki_id, revision.rev_id, revision.rev_dt, raw.meta, page.page_title);
}

/**
 * schema.slim_revert(): a tags-change event that newly adds mw-reverted, as a revert record, or null.
 * `$schema` picks the parser: the v1 stream nests its facts, the legacy stream (deprecated by Wikimedia on
 * 30 November 2026) is flat and lists tag names.
 */
export function slimRevert(raw) {
  if (!isObj(raw)) return null;
  if (typeof raw.$schema === "string" && raw.$schema.startsWith(TAGS_CHANGE_V1)) return slimRevertV1(raw);
  const tags = raw.tags;
  const prior = or(raw.prior_state, {});
  if (!Array.isArray(tags) || !isObj(prior)) return null;
  const priorTags = or(prior.tags, []);
  if (!Array.isArray(priorTags) || !tags.includes(REVERTED_TAG) || priorTags.includes(REVERTED_TAG)) return null;
  return revertRecord(raw.database, raw.rev_id, raw.rev_timestamp, raw.meta, raw.page_title);
}

const newStats = () => ({
  edits: 0, // edit events accepted after dedup
  edits_with_revision: 0,
  reverts: 0, // revert tags accepted after dedup
  late_edits: 0,
  late_reverts: 0,
  duplicate_edits: 0,
  duplicate_reverts: 0,
  matched: 0,
  edits_window_closed: 0, // edits whose 30-minute window has fully passed
  matched_window_closed: 0, // ...and were reverted inside it
  reverts_closed: 0, // revert tags evicted from state
  reverts_closed_matched: 0, // ...that had found their edit
  max_state_edits: 0,
  max_state_reverts: 0,
});

export class RevertJoin {
  /**
   * @param {{windowSeconds?: number, lateSeconds?: number, onMatch?: (m: object) => void,
   *          onEditClosed?: (e: object) => void}} [opts]
   */
  constructor(opts = {}) {
    this.windowSeconds = opts.windowSeconds ?? 1800;
    this.lateSeconds = opts.lateSeconds ?? 120;
    this.onMatch = opts.onMatch || (() => {});
    this.onEditClosed = opts.onEditClosed || (() => {});
    this.edits = new Map(); // wiki|rev_id -> edit held for the join
    this.reverts = new Map(); // wiki|rev_id -> revert tag held for the join
    this.seenEdits = new Map(); // wiki|id -> event_ts, for dedup
    this.seenReverts = new Map(); // wiki|rev_id -> tagged_ts, for dedup
    this.maxEditTs = -Infinity;
    this.maxRevertTs = -Infinity;
    this.evictedAt = -Infinity;
    this.stats = newStats();
  }

  /** Spark's global watermark with the default "min" policy; none until both inputs have data. */
  get watermark() {
    if (this.maxEditTs === -Infinity || this.maxRevertTs === -Infinity) return -Infinity;
    return Math.min(this.maxEditTs, this.maxRevertTs) - this.lateSeconds;
  }

  get stateSize() {
    return { edits: this.edits.size, reverts: this.reverts.size };
  }

  /** Add one parsed edit (from slimEdit). `extra` rides along to the match (title, server, editor type...). */
  addEdit(e, extra = {}) {
    if (e.event_ts < this.watermark) {
      this.stats.late_edits++;
      return false;
    }
    const seenKey = `${e.wiki}|${e.id}`;
    if (this.seenEdits.has(seenKey)) {
      this.stats.duplicate_edits++;
      return false;
    }
    this.seenEdits.set(seenKey, e.event_ts);
    this.stats.edits++;
    if (e.event_ts > this.maxEditTs) this.maxEditTs = e.event_ts;
    if (e.rev_id !== null && e.rev_id !== undefined) {
      this.stats.edits_with_revision++;
      const key = `${e.wiki}|${e.rev_id}`;
      const held = { ...e, extra, matched: false };
      // Two edit events with the same revision are kept apart; the first one held wins, like a set of rows
      // where only one can satisfy the dedup on the revert side.
      if (!this.edits.has(key)) this.edits.set(key, held);
      const r = this.reverts.get(key);
      if (r && this.edits.get(key) === held) this.#tryMatch(held, r);
    }
    this.#evict();
    return true;
  }

  /** Add one parsed revert tag (from slimRevert). */
  addRevert(r) {
    if (r.tagged_ts < this.watermark) {
      this.stats.late_reverts++;
      return false;
    }
    const key = `${r.wiki}|${r.rev_id}`;
    if (this.seenReverts.has(key)) {
      this.stats.duplicate_reverts++;
      return false;
    }
    this.seenReverts.set(key, r.tagged_ts);
    this.stats.reverts++;
    if (r.tagged_ts > this.maxRevertTs) this.maxRevertTs = r.tagged_ts;
    const held = { ...r, matched: false };
    this.reverts.set(key, held);
    const e = this.edits.get(key);
    if (e) this.#tryMatch(e, held);
    this.#evict();
    return true;
  }

  #tryMatch(e, r) {
    if (e.matched || r.matched) return;
    if (r.tagged_ts < e.event_ts || r.tagged_ts > e.event_ts + this.windowSeconds) return;
    e.matched = true;
    r.matched = true;
    this.stats.matched++;
    this.onMatch({
      wiki: e.wiki,
      rev_id: e.rev_id,
      rc_id: e.id,
      type: e.type,
      bot: e.bot,
      title: e.title,
      bytes_delta: e.bytes_delta,
      event_ts: e.event_ts,
      rev_ts: r.rev_ts,
      tagged_ts: r.tagged_ts,
      seconds_to_revert: r.tagged_ts - e.event_ts,
      extra: e.extra,
    });
  }

  #closeEdit(key, e) {
    this.edits.delete(key);
    this.stats.edits_window_closed++;
    if (e.matched) this.stats.matched_window_closed++;
    this.onEditClosed(e);
  }

  #closeRevert(key, r) {
    this.reverts.delete(key);
    this.stats.reverts_closed++;
    if (r.matched) this.stats.reverts_closed_matched++;
  }

  #evict() {
    const wm = this.watermark;
    // Event times are whole seconds, so the watermark moves at most once a second: scan only when it does.
    if (wm !== -Infinity && wm !== this.evictedAt) {
      this.evictedAt = wm;
      for (const [k, e] of this.edits) if (e.event_ts + this.windowSeconds < wm) this.#closeEdit(k, e);
      for (const [k, r] of this.reverts) if (r.tagged_ts < wm) this.#closeRevert(k, r);
      for (const [k, ts] of this.seenEdits) if (ts + this.lateSeconds < wm) this.seenEdits.delete(k);
      for (const [k, ts] of this.seenReverts) if (ts + this.lateSeconds < wm) this.seenReverts.delete(k);
    }
    const s = this.stats;
    if (this.edits.size > s.max_state_edits) s.max_state_edits = this.edits.size;
    if (this.reverts.size > s.max_state_reverts) s.max_state_reverts = this.reverts.size;
  }

  /** End of input: close every window, as Spark does when the query drains. */
  flush() {
    for (const [k, e] of [...this.edits]) this.#closeEdit(k, e);
    for (const [k, r] of [...this.reverts]) this.#closeRevert(k, r);
    this.seenEdits.clear();
    this.seenReverts.clear();
  }
}

/** Editor type without the name: the page never shows usernames. */
export function editorType(raw) {
  if (raw && raw.bot) return "bot";
  const u = raw && typeof raw.user === "string" ? raw.user : "";
  if (u.startsWith("~")) return "temporary account";
  if (/^\d{1,3}(\.\d{1,3}){3}$/.test(u) || /^[0-9a-f:]+$/i.test(u) && u.includes(":")) return "IP address";
  return "registered";
}
