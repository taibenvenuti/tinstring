// Transactional reply ledger: a Durable Object (SQLite) that makes the
// daily cap and duplicate-reply guard hard guarantees instead of
// eventually-consistent KV check-then-update.
//
// One ledger instance per participant (idFromName(participant)). Every
// reply attempt first claims a row keyed by
//   claim_key = sha256(participant | reply_to.from | reply_to.id | body_hash)
// inside a single SQLite transaction that also enforces the daily cap:
// concurrent claims serialize in the DO, so the cap cannot be raced and
// an identical retry can never create a second claim.
//
// The claim fixes a stable outgoing envelope ID (derived deterministically
// from the claim key) and the envelope `created` instant. If the Worker
// crashes or times out after the relay accepted the reply but before the
// receipt was stored, a retry with the same reply_to+body resumes the
// same claim and re-sends the byte-identical envelope; the relay's
// idempotent (sender, id) binding returns the original receipt with
// duplicate:true instead of delivering twice. Once complete() stores
// the receipt, retries return that stored receipt directly.
//
// States: claimed -> sent (receipt stored) | released (relay definitively
// denied; row deleted, cap slot freed). Before the relay send, the
// Worker calls markAttempted() in its own transaction, recording
// attempted_at and the envelope hash. That splits claimed rows in two:
//   - never attempted: nothing may have reached the relay, so the row
//     may expire (24 h ageing, or a capped-day resume) and a later
//     retry claims fresh;
//   - attempted: the relay may already have accepted the envelope, so
//     the immutable reservation (outgoing ID + envelope `created` +
//     envelope hash) is NEVER deleted by ageing or cap blocks. Deleting
//     it would let a later retry reuse the deterministic outgoing ID
//     with a new `created` instant, and the relay's idempotent-envelope
//     binding would reject that instead of returning the original
//     receipt. An attempted row leaves only via complete() (receipt
//     stored, kept 7 days) or release() on a definitive relay denial.
//
// Upgrade note: ledgers created before attempt tracking have pending
// claims with no attempted_at, and the old code may already have sent
// those replies (receipt lost) — there is no record either way. The
// one-time schema migration (ledger_meta schema_version < 2) therefore
// backfills every pre-existing pending claim as possibly sent
// (attempted_at = its created_at), giving it retained-claim
// semantics. The gate is the schema version, never NULL values:
// claims created after the migration start genuinely never-attempted
// and are never backfilled on later restarts. A legacy claim that
// turns out never to have been sent is merely retained longer than
// strictly needed; it still completes or releases normally.
//
// Daily cap accounting is by UTC day the send is (re-)attempted and
// its receipt confirmed, not the original claim day: a pending claim
// resumed on a later UTC day is re-checked against today's cap inside
// the claim transaction and its reservation moves to today
// (yesterday's slot is freed) before any send. If today is already
// full: a never-attempted claim expires (row deleted, claimExpired)
// and a later retry claims fresh; an attempted claim is retained
// (claimRetained) and the retry is denied daily_limit_exceeded for
// today only — a later uncapped day resumes the byte-identical
// envelope, the relay dedupes if it had accepted it, and the reply
// counts against that resume day's cap (counted exactly once, on the
// day its receipt is confirmed). The outgoing ID and envelope
// `created` instant never change.

const DAY_MS = 86_400_000;
export const CLAIM_TTL_MS = DAY_MS;
export const RECEIPT_TTL_MS = 7 * DAY_MS;

const CROCKFORD = "0123456789ABCDEFGHJKMNPQRSTVWXYZ";

// Deterministic ULID-shaped ID from a hex claim key. Same claim -> same
// outgoing ID on every retry. First char is constrained to 0-7 so the
// value also parses as a 48-bit-timestamp ULID.
export function outgoingIdFor(claimKey) {
  const hex = String(claimKey).replace(/[^0-9a-f]/gi, "");
  let out = CROCKFORD[parseInt(hex.slice(0, 2) || "0", 16) % 8];
  for (let i = 0; i < 25; i++) {
    const byte = parseInt(hex.slice(2 + i * 2, 4 + i * 2) || "0", 16);
    out += CROCKFORD[byte % 32];
  }
  return out;
}

export const dayOf = (now) => new Date(now).toISOString().slice(0, 10);

// Core ledger logic over a synchronous SQL executor:
//   exec(query, ...params) -> array of row objects
//   transaction(fn) -> fn() result, atomic
// Kept executor-agnostic so unit tests run it on node:sqlite while the
// DO runs it on ctx.storage.sql.
export function createLedger({ exec, transaction }) {
  exec(`CREATE TABLE IF NOT EXISTS replies (
    claim_key TEXT PRIMARY KEY,
    outgoing_id TEXT NOT NULL,
    state TEXT NOT NULL,
    day TEXT NOT NULL,
    reply_to TEXT NOT NULL,
    body_hash TEXT NOT NULL,
    envelope_created TEXT NOT NULL,
    receipt TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    attempted_at INTEGER,
    envelope_hash TEXT
  )`);
  // One-time migration to schema version 2 (attempt tracking),
  // gated on the ledger_meta schema_version so it runs exactly once
  // per ledger and never re-backfills claims created afterwards.
  // (PRAGMA user_version is not usable: the Durable Object SQL
  // authorizer refuses it.) Pre-upgrade pending claims may already
  // have been sent by the old code with the receipt lost, so they
  // are backfilled as possibly sent (attempted_at = created_at):
  // retained on cap blocks, never aged out, byte-identical resume.
  // Completed rows are untouched. envelope_hash stays NULL for
  // legacy rows (the envelope is not reconstructable from the
  // stored fields alone); attempted semantics do not depend on it,
  // and markAttempted on resume fills the hash without overwriting
  // the legacy attempted_at. This also covers ledgers already
  // column-migrated by the interim code that added the columns
  // without backfilling: they have no ledger_meta row either, so
  // their pending claims get the same treatment.
  exec(`CREATE TABLE IF NOT EXISTS ledger_meta (
    key TEXT PRIMARY KEY, value TEXT NOT NULL)`);
  const schemaVersion = Number(exec(
    "SELECT value FROM ledger_meta WHERE key = 'schema_version'"
  )[0]?.value ?? 0);
  if (schemaVersion < 2) {
    transaction(() => {
      const columns = exec("PRAGMA table_info(replies)")
        .map((c) => c.name);
      if (!columns.includes("attempted_at")) {
        exec("ALTER TABLE replies ADD COLUMN attempted_at INTEGER");
      }
      if (!columns.includes("envelope_hash")) {
        exec("ALTER TABLE replies ADD COLUMN envelope_hash TEXT");
      }
      exec("UPDATE replies SET attempted_at = created_at " +
           "WHERE state = 'claimed' AND attempted_at IS NULL");
      exec("INSERT OR REPLACE INTO ledger_meta (key, value) " +
           "VALUES ('schema_version', '2')");
    });
  }
  exec(`CREATE INDEX IF NOT EXISTS replies_day ON replies(day, state)`);

  const row = (claimKey) =>
    exec("SELECT * FROM replies WHERE claim_key = ?", claimKey)[0] ?? null;
  const view = (r, extra = {}) => ({
    state: r.state,
    outgoingId: r.outgoing_id,
    envelopeCreated: r.envelope_created,
    attempted: r.attempted_at != null,
    attemptedAt: r.attempted_at ?? null,
    envelopeHash: r.envelope_hash ?? null,
    receipt: r.receipt ? JSON.parse(r.receipt) : null,
    ...extra,
  });

  return {
    // Atomically claim one reply slot. Returns one of:
    //   {state:"claimed", outgoingId, envelopeCreated, resumed, repliesToday}
    //   {state:"sent", outgoingId, envelopeCreated, receipt, duplicate:true}
    //   {state:"denied", code:"daily_limit_exceeded", repliesToday,
    //    claimExpired?|claimRetained?}
    claim({ claimKey, replyTo, bodyHash, maxPerDay, now }) {
      const unlimited = maxPerDay === "unlimited";
      if (!unlimited &&
          (!Number.isInteger(maxPerDay) || maxPerDay < 0 || maxPerDay > 1000)) {
        return { state: "denied", code: "grant_not_configured" };
      }
      // Unlimited skips only the quota comparison. Keep day accounting and
      // receipt/claim handling intact, including when a cap is restored.
      return transaction(() => {
        // Ageing deletes only never-attempted claims: an attempted
        // reservation may correspond to a relay-accepted envelope
        // and must stay recoverable however old it gets.
        exec("DELETE FROM replies WHERE state = 'claimed' " +
             "AND attempted_at IS NULL AND created_at < ?",
             now - CLAIM_TTL_MS);
        exec("DELETE FROM replies WHERE state = 'sent' " +
             "AND updated_at < ?", now - RECEIPT_TTL_MS);
        const existing = row(claimKey);
        const day = dayOf(now);
        const repliesToday = exec(
          "SELECT COUNT(*) AS n FROM replies WHERE day = ? " +
          "AND state IN ('claimed', 'sent')", day)[0].n;
        if (existing?.state === "sent") {
          return view(existing, { duplicate: true, repliesToday });
        }
        if (existing?.state === "claimed") {
          if (existing.day < day) {
            // Resumed after UTC midnight: the send will be accepted
            // today, so it must count against today's cap, not
            // yesterday's reservation.
            if (!unlimited && repliesToday >= maxPerDay) {
              if (existing.attempted_at != null) {
                // The relay may already have accepted this envelope.
                // Keep the immutable reservation; deny for today
                // only. A later uncapped day resumes byte-identical
                // and counts against that day.
                return view(existing, {
                  state: "denied", code: "daily_limit_exceeded",
                  repliesToday, claimRetained: true });
              }
              exec("DELETE FROM replies WHERE claim_key = ?", claimKey);
              return { state: "denied", code: "daily_limit_exceeded",
                       repliesToday, claimExpired: true };
            }
            exec("UPDATE replies SET day = ?, updated_at = ? " +
                 "WHERE claim_key = ?", day, now, claimKey);
            return view(row(claimKey),
              { resumed: true, repliesToday: repliesToday + 1 });
          }
          return view(existing, { resumed: true, repliesToday });
        }
        if (!unlimited && repliesToday >= maxPerDay) {
          return { state: "denied", code: "daily_limit_exceeded",
                   repliesToday };
        }
        const outgoingId = outgoingIdFor(claimKey);
        const envelopeCreated = new Date(now).toISOString();
        exec(`INSERT INTO replies (claim_key, outgoing_id, state, day,
                reply_to, body_hash, envelope_created, receipt,
                created_at, updated_at)
              VALUES (?, ?, 'claimed', ?, ?, ?, ?, NULL, ?, ?)`,
          claimKey, outgoingId, day, JSON.stringify(replyTo), bodyHash,
          envelopeCreated, now, now);
        return view(row(claimKey),
          { resumed: false, repliesToday: repliesToday + 1 });
      });
    },

    // Record, transactionally and BEFORE the relay send, that this
    // envelope may reach the relay. From here the reservation is
    // immutable: ageing and cap blocks retain it (see header).
    // Idempotent: the first attempt's timestamp/hash win, so a retry
    // can never rewrite the envelope it is resuming.
    markAttempted({ claimKey, envelopeHash, now }) {
      return transaction(() => {
        const existing = row(claimKey);
        if (!existing) return { state: "missing" };
        if (existing.state === "sent") return view(existing,
          { duplicate: true });
        exec("UPDATE replies SET attempted_at = " +
             "COALESCE(attempted_at, ?), envelope_hash = " +
             "COALESCE(envelope_hash, ?), updated_at = ? " +
             "WHERE claim_key = ?",
          now, envelopeHash ?? null, now, claimKey);
        return view(row(claimKey));
      });
    },

    // Store the relay receipt. Idempotent: completing twice keeps the
    // first receipt.
    complete({ claimKey, receipt, now }) {
      return transaction(() => {
        const existing = row(claimKey);
        if (!existing) return { state: "missing" };
        if (existing.state === "sent") return view(existing,
          { duplicate: true });
        exec("UPDATE replies SET state = 'sent', receipt = ?, " +
             "updated_at = ? WHERE claim_key = ?",
          JSON.stringify(receipt), now, claimKey);
        return view(row(claimKey), { duplicate: false });
      });
    },

    // Relay definitively denied the send: free the claim and its cap
    // slot. Never releases a sent row.
    release({ claimKey }) {
      return transaction(() => {
        const existing = row(claimKey);
        if (!existing) return { state: "missing" };
        if (existing.state === "sent") return view(existing);
        exec("DELETE FROM replies WHERE claim_key = ?", claimKey);
        return { state: "released" };
      });
    },

    countToday(now) {
      return exec(
        "SELECT COUNT(*) AS n FROM replies WHERE day = ? " +
        "AND state IN ('claimed', 'sent')", dayOf(now))[0].n;
    },
  };
}

// Durable Object wrapper. Dynamic import with a plain-class fallback so
// this module also loads under Node for unit tests (same pattern as the
// relay Worker). RPC into a DO requires extends DurableObject — a plain
// class is refused by the runtime (the d5ec289 lesson).
let DurableObjectBase;
try {
  ({ DurableObject: DurableObjectBase } =
    await import("cloudflare:workers"));
} catch {
  DurableObjectBase = class {
    constructor(ctx, env) { this.ctx = ctx; this.env = env; }
  };
}

export class ReplyLedger extends DurableObjectBase {
  constructor(ctx, env) {
    super(ctx, env);
    const sql = ctx.storage.sql;
    this.ledger = createLedger({
      exec: (query, ...params) => sql.exec(query, ...params).toArray(),
      transaction: (fn) => ctx.storage.transactionSync(fn),
    });
  }
  async claim(args) { return this.ledger.claim(args); }
  async markAttempted(args) { return this.ledger.markAttempted(args); }
  async complete(args) { return this.ledger.complete(args); }
  async release(args) { return this.ledger.release(args); }
  async countToday(now) { return this.ledger.countToday(now); }
}
