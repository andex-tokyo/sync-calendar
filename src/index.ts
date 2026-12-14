export interface Env {
  DB: D1Database;
  ADMIN_TOKEN: string;
  GOOGLE_CLIENT_ID: string;
  GOOGLE_CLIENT_SECRET: string;
  OAUTH_REDIRECT_URI: string;
  CALENDAR_A_ID: string;
  CALENDAR_B_ID: string;
  SYNC_DAYS: string;
  ENABLE_DELETE_SYNC: string;
  MAX_SUBREQUESTS?: string;
  MAX_DB_QUERIES?: string;
  FULL_SYNC_INTERVAL_DAYS?: string;
}

export type Side = "a" | "b";
export type TriggerType = "manual" | "cron";

interface GoogleTokenResponse {
  access_token: string;
  expires_in: number;
  refresh_token?: string;
  scope?: string;
  token_type?: string;
}

interface StoredToken {
  access_token: string;
  refresh_token: string | null;
  expires_at: number;
}

export interface CalendarDateTime {
  date?: string | null;
  dateTime?: string | null;
  timeZone?: string | null;
}

export interface CalendarAttendee {
  email?: string;
  self?: boolean;
  responseStatus?: string;
}

export interface CalendarEvent {
  id: string;
  etag?: string;
  status?: string;
  eventType?: string;
  summary?: string;
  description?: string;
  location?: string;
  start?: CalendarDateTime;
  end?: CalendarDateTime;
  updated?: string;
  attendees?: CalendarAttendee[];
}

interface EventsListResponse {
  items?: CalendarEvent[];
  nextPageToken?: string;
  nextSyncToken?: string;
}

export interface EventPair {
  pair_id: string;
  calendar_a_event_id: string | null;
  calendar_b_event_id: string | null;
  last_synced_hash_a: string | null;
  last_synced_hash_b: string | null;
  last_synced_updated_a: string | null;
  last_synced_updated_b: string | null;
  status: string;
  deleted_a_at: string | null;
  deleted_b_at: string | null;
}

interface PairMaps {
  byA: Map<string, EventPair>;
  byB: Map<string, EventPair>;
  byId: Map<string, EventPair>;
}

export interface SyncStats {
  createdA: number;
  createdB: number;
  updatedA: number;
  updatedB: number;
  deletedA: number;
  deletedB: number;
  recordedDeletes: number;
  skipped: number;
  conflicts: number;
  errors: number;
  deferred: number;
  fullSyncs: number;
  incrementalSyncs: number;
}

interface RunOutcome {
  partial: boolean;
  retryableFailure: boolean;
}

export interface SyncResult {
  ok: boolean;
  partial?: boolean;
  message: string;
  stats?: SyncStats;
}

export class ApiBudget {
  readonly max: number;
  used = 0;

  constructor(max: number) {
    this.max = max;
  }

  consume(count = 1): void {
    this.used += count;
  }

  remaining(): number {
    return Math.max(0, this.max - this.used);
  }

  canAfford(cost: number): boolean {
    return this.remaining() >= cost;
  }
}

const GOOGLE_TOKEN_URL = "https://oauth2.googleapis.com/token";
const GOOGLE_AUTH_URL = "https://accounts.google.com/o/oauth2/v2/auth";
const GOOGLE_CALENDAR_BASE = "https://www.googleapis.com/calendar/v3";
const TOKEN_ROW_ID = "google";
const LOCK_NAME = "calendar-sync";
const LOCK_TTL_MS = 9 * 60 * 1000;
const TOKEN_REFRESH_MARGIN_MS = 5 * 60 * 1000;
const DEFAULT_SYNC_DAYS = 60;
const DEFAULT_MAX_SUBREQUESTS = 40;
const MIN_MAX_SUBREQUESTS = 10;
const DEFAULT_MAX_DB_QUERIES = 40;
const MIN_MAX_DB_QUERIES = 10;
const DB_RESERVE_FOR_FINALIZE = 4;
const DEFAULT_FULL_SYNC_INTERVAL_DAYS = 7;
const MAX_RETRY_AFTER_MS = 15 * 1000;
const D1_IN_CHUNK_SIZE = 80;
const D1_BATCH_CHUNK_SIZE = 50;
const SYNC_RUNS_RETENTION_MS = 48 * 60 * 60 * 1000;
const RECURRING_INSTANCE_SUFFIX_RE = /_\d{8}(?:T\d{6}Z)?$/;

const jsonHeaders = {
  "content-type": "application/json; charset=utf-8"
};

export default {
  async fetch(request: Request, env: Env): Promise<Response> {
    const url = new URL(request.url);

    try {
      if (request.method === "GET" && url.pathname === "/health") {
        return json({ ok: true });
      }

      if (request.method === "GET" && url.pathname === "/oauth/start") {
        requireAdminForOauthStart(request, env);
        return oauthStart(request, env);
      }

      if (request.method === "GET" && url.pathname === "/oauth/callback") {
        return oauthCallback(request, env);
      }

      if (url.pathname === "/sync" && request.method === "POST") {
        requireAdmin(request, env);
        const result = await runSync(env, "manual");
        return json(result, result.ok ? 200 : 409);
      }

      if (url.pathname === "/sync/status" && request.method === "GET") {
        requireAdmin(request, env);
        return json(await getStatus(env));
      }

      return json({ ok: false, error: "not_found" }, 404);
    } catch (error) {
      log("error", "request_failed", { path: url.pathname, error: errorMessage(error) });
      const status = error instanceof HttpError ? error.status : 500;
      return json({ ok: false, error: errorMessage(error) }, status);
    }
  },

  async scheduled(_event: ScheduledEvent, env: Env, ctx: ExecutionContext): Promise<void> {
    ctx.waitUntil(runSync(env, "cron"));
  }
};

async function oauthStart(request: Request, env: Env): Promise<Response> {
  const state = await createState(env);
  const url = new URL(GOOGLE_AUTH_URL);
  url.searchParams.set("client_id", env.GOOGLE_CLIENT_ID);
  url.searchParams.set("redirect_uri", env.OAUTH_REDIRECT_URI || new URL("/oauth/callback", request.url).toString());
  url.searchParams.set("response_type", "code");
  url.searchParams.set("scope", "https://www.googleapis.com/auth/calendar.events");
  url.searchParams.set("access_type", "offline");
  url.searchParams.set("prompt", "consent");
  url.searchParams.set("state", state);
  return Response.redirect(url.toString(), 302);
}

async function oauthCallback(request: Request, env: Env): Promise<Response> {
  const url = new URL(request.url);
  const code = url.searchParams.get("code");
  const state = url.searchParams.get("state");
  const error = url.searchParams.get("error");

  if (error) throw new HttpError(400, `oauth_error:${error}`);
  if (!code || !state || !(await verifyState(env, state))) {
    throw new HttpError(400, "invalid_oauth_callback");
  }

  const token = await fetchToken({
    client_id: env.GOOGLE_CLIENT_ID,
    client_secret: env.GOOGLE_CLIENT_SECRET,
    code,
    grant_type: "authorization_code",
    redirect_uri: env.OAUTH_REDIRECT_URI || new URL("/oauth/callback", request.url).toString()
  });

  await saveToken(env, token);
  return html("OAuth completed. You can close this tab and run POST /sync.");
}

export async function runSync(env: Env, triggerType: TriggerType): Promise<SyncResult> {
  const runId = crypto.randomUUID();
  const startedAt = nowIso();
  const owner = `${triggerType}:${runId}`;
  const stats = emptyStats();
  const outcome: RunOutcome = { partial: false, retryableFailure: false };
  const config = getConfig(env);
  const dbBudget = new ApiBudget(config.maxDbQueries);

  dbBudget.consume();
  await env.DB.prepare(
    "INSERT INTO sync_runs (id, trigger_type, status, started_at, stats_json) VALUES (?, ?, 'running', ?, ?)"
  ).bind(runId, triggerType, startedAt, JSON.stringify(stats)).run();

  const lock = await acquireLock(env, owner, dbBudget);
  if (!lock) {
    await finishRun(env, runId, "skipped", "sync_already_running", stats, dbBudget);
    return { ok: false, message: "sync_already_running", stats };
  }

  try {
    const budget = new ApiBudget(config.maxSubrequests);
    const accessToken = await getAccessToken(env, budget, dbBudget);
    const range = syncRange(config.syncDays);

    const [aChanges, bChanges] = await Promise.all([
      listChangedEvents(env, accessToken, config.calendarAId, range, config.fullSyncIntervalMs, stats, budget, dbBudget),
      listChangedEvents(env, accessToken, config.calendarBId, range, config.fullSyncIntervalMs, stats, budget, dbBudget)
    ]);

    const eventMapA = eventMapById(aChanges.events);
    const eventMapB = eventMapById(bChanges.events);
    const uniqueAEvents = [...eventMapA.values()];
    const uniqueBEvents = [...eventMapB.values()];

    const { pairMaps, expandedCancelledPairs } = await loadPairMapsForEvents(env, uniqueAEvents, uniqueBEvents, dbBudget);
    const expandedCancelledPairIds = new Set(expandedCancelledPairs.map((pair) => pair.pair_id));
    const newlyPairedIds = await pairExistingMatchingEvents(
      env,
      uniqueAEvents,
      uniqueBEvents,
      range,
      stats,
      pairMaps,
      dbBudget,
      outcome
    );

    const touched = await collectTouchedPairs(
      env,
      accessToken,
      config,
      range,
      uniqueAEvents,
      uniqueBEvents,
      expandedCancelledPairs,
      stats,
      pairMaps,
      newlyPairedIds,
      budget,
      dbBudget,
      outcome
    );

    for (const pair of touched) {
      const knownEventA = pair.calendar_a_event_id && eventMapA.has(pair.calendar_a_event_id)
        ? eventMapA.get(pair.calendar_a_event_id)!
        : undefined;
      const knownEventB = pair.calendar_b_event_id && eventMapB.has(pair.calendar_b_event_id)
        ? eventMapB.get(pair.calendar_b_event_id)!
        : undefined;

      await reconcilePair(
        env,
        accessToken,
        config,
        pair,
        stats,
        pairMaps,
        budget,
        dbBudget,
        outcome,
        aChanges.fullSync,
        bChanges.fullSync,
        expandedCancelledPairIds.has(pair.pair_id),
        knownEventA,
        knownEventB
      );
    }

    if (outcome.partial || outcome.retryableFailure) {
      const message = outcome.partial ? "partial_sync_budget_reached" : "partial_sync_retryable_conflict";
      await finishRun(env, runId, "partial", message, stats, dbBudget);
      log("warn", "sync_completed_partial", {
        runId,
        triggerType,
        message,
        stats,
        subrequestsUsed: budget.used,
        dbQueriesUsed: dbBudget.used
      });
      return { ok: true, partial: true, message, stats };
    }

    await finalizeSuccessfulRun(env, runId, config, aChanges, bChanges, stats, dbBudget);
    await cleanupOldSyncRunsIfDue(env, aChanges.fullSync || bChanges.fullSync, dbBudget);
    log("info", "sync_completed", {
      runId,
      triggerType,
      stats,
      subrequestsUsed: budget.used,
      dbQueriesUsed: dbBudget.used
    });
    return { ok: true, partial: false, message: "ok", stats };
  } catch (error) {
    await finishRun(env, runId, "failed", errorMessage(error), stats, dbBudget);
    log("error", "sync_failed", { runId, triggerType, error: errorMessage(error), stats, dbQueriesUsed: dbBudget.used });
    throw error;
  } finally {
    await releaseLock(env, owner, dbBudget);
  }
}

async function collectTouchedPairs(
  env: Env,
  accessToken: string,
  config: ReturnType<typeof getConfig>,
  range: { timeMin: string; timeMax: string },
  aEvents: CalendarEvent[],
  bEvents: CalendarEvent[],
  expandedCancelledPairs: EventPair[],
  stats: SyncStats,
  pairMaps: PairMaps,
  newlyPairedIds: Set<string>,
  budget: ApiBudget,
  dbBudget: ApiBudget,
  outcome: RunOutcome
): Promise<EventPair[]> {
  const pairs = new Map<string, EventPair>();

  for (const event of aEvents) {
    const pair = await findOrCreatePairForChangedEvent(
      env,
      accessToken,
      config,
      range,
      "a",
      event,
      stats,
      pairMaps,
      newlyPairedIds,
      budget,
      dbBudget,
      outcome
    );
    if (pair) pairs.set(pair.pair_id, pair);
  }

  for (const event of bEvents) {
    const pair = await findOrCreatePairForChangedEvent(
      env,
      accessToken,
      config,
      range,
      "b",
      event,
      stats,
      pairMaps,
      newlyPairedIds,
      budget,
      dbBudget,
      outcome
    );
    if (pair) pairs.set(pair.pair_id, pair);
  }

  for (const pair of expandedCancelledPairs) {
    if (!newlyPairedIds.has(pair.pair_id)) {
      pairs.set(pair.pair_id, pair);
    }
  }

  return [...pairs.values()];
}

async function pairExistingMatchingEvents(
  env: Env,
  aEvents: CalendarEvent[],
  bEvents: CalendarEvent[],
  range: { timeMin: string; timeMax: string },
  stats: SyncStats,
  pairMaps: PairMaps,
  dbBudget: ApiBudget,
  outcome: RunOutcome
): Promise<Set<string>> {
  const newlyPairedIds = new Set<string>();
  const availableB = new Map<string, CalendarEvent[]>();

  for (const event of bEvents) {
    if (!shouldSyncEvent(event) || !isWithinSyncWindow(event, range) || pairMaps.byB.has(event.id)) continue;
    const key = eventMatchKey(event);
    const bucket = availableB.get(key) ?? [];
    bucket.push(event);
    availableB.set(key, bucket);
  }

  const pendingPairs: Array<{ pair: EventPair; stmt: D1PreparedStatement }> = [];

  for (const eventA of aEvents) {
    if (!shouldSyncEvent(eventA) || !isWithinSyncWindow(eventA, range) || pairMaps.byA.has(eventA.id)) continue;
    const key = eventMatchKey(eventA);
    const bucket = availableB.get(key);
    const eventB = bucket?.shift();
    if (!eventB) continue;
    if (bucket && bucket.length === 0) availableB.delete(key);

    const now = nowIso();
    const pair: EventPair = {
      pair_id: crypto.randomUUID(),
      calendar_a_event_id: eventA.id,
      calendar_b_event_id: eventB.id,
      last_synced_hash_a: await eventHash(eventA),
      last_synced_hash_b: await eventHash(eventB),
      last_synced_updated_a: eventA.updated ?? null,
      last_synced_updated_b: eventB.updated ?? null,
      status: "active",
      deleted_a_at: null,
      deleted_b_at: null
    };

    const stmt = env.DB.prepare(
      `INSERT INTO event_pairs (
        pair_id, calendar_a_event_id, calendar_b_event_id,
        last_synced_hash_a, last_synced_hash_b,
        last_synced_updated_a, last_synced_updated_b,
        status, last_seen_at, updated_at
      ) VALUES (?, ?, ?, ?, ?, ?, ?, 'active', ?, ?)`
    ).bind(
      pair.pair_id,
      pair.calendar_a_event_id,
      pair.calendar_b_event_id,
      pair.last_synced_hash_a,
      pair.last_synced_hash_b,
      pair.last_synced_updated_a,
      pair.last_synced_updated_b,
      now,
      now
    );

    pendingPairs.push({ pair, stmt });
  }

  for (let i = 0; i < pendingPairs.length; i += D1_BATCH_CHUNK_SIZE) {
    if (!dbBudget.canAfford(1 + DB_RESERVE_FOR_FINALIZE)) {
      outcome.partial = true;
      stats.deferred += pendingPairs.length - i;
      break;
    }
    const chunk = pendingPairs.slice(i, i + D1_BATCH_CHUNK_SIZE);
    dbBudget.consume();
    await env.DB.batch(chunk.map((item) => item.stmt));

    for (const { pair } of chunk) {
      addPairToMaps(pairMaps, pair);
      newlyPairedIds.add(pair.pair_id);
      stats.skipped++;
      log("info", "existing_matching_events_paired", {
        eventAId: pair.calendar_a_event_id,
        eventBId: pair.calendar_b_event_id
      });
    }
  }

  return newlyPairedIds;
}

async function findOrCreatePairForChangedEvent(
  env: Env,
  accessToken: string,
  config: ReturnType<typeof getConfig>,
  range: { timeMin: string; timeMax: string },
  side: Side,
  event: CalendarEvent,
  stats: SyncStats,
  pairMaps: PairMaps,
  newlyPairedIds: Set<string>,
  budget: ApiBudget,
  dbBudget: ApiBudget,
  outcome: RunOutcome
): Promise<EventPair | null> {
  const existing = side === "a" ? pairMaps.byA.get(event.id) : pairMaps.byB.get(event.id);
  if (existing) {
    return newlyPairedIds.has(existing.pair_id) ? null : existing;
  }

  if (!shouldSyncEvent(event)) {
    if (event.status !== "cancelled") {
      stats.skipped++;
      log("info", "event_skipped_unsupported_or_declined", { side, eventId: event.id, eventType: event.eventType ?? "default" });
    }
    return null;
  }

  if (!isWithinSyncWindow(event, range)) {
    stats.skipped++;
    return null;
  }

  if (!budget.canAfford(1) || !dbBudget.canAfford(1 + DB_RESERVE_FOR_FINALIZE)) {
    outcome.partial = true;
    stats.deferred++;
    return null;
  }

  const fromCalendar = side === "a" ? config.calendarAId : config.calendarBId;
  const toCalendar = side === "a" ? config.calendarBId : config.calendarAId;

  let copied: CalendarEvent;
  try {
    copied = await createEvent(accessToken, toCalendar, toWritableEvent(event, false), budget);
  } catch (error) {
    if (isPermanentEventError(error)) {
      stats.errors++;
      log("error", "event_create_permanent_error", { fromCalendar, toCalendar, sourceEventId: event.id, error: errorMessage(error) });
      return null;
    }
    throw error;
  }

  const pairId = crypto.randomUUID();
  const now = nowIso();

  const aId = side === "a" ? event.id : copied.id;
  const bId = side === "a" ? copied.id : event.id;
  const hashA = side === "a" ? await eventHash(event) : await eventHash(copied);
  const hashB = side === "a" ? await eventHash(copied) : await eventHash(event);
  const updatedA = side === "a" ? event.updated ?? null : copied.updated ?? null;
  const updatedB = side === "a" ? copied.updated ?? null : event.updated ?? null;

  const pair: EventPair = {
    pair_id: pairId,
    calendar_a_event_id: aId,
    calendar_b_event_id: bId,
    last_synced_hash_a: hashA,
    last_synced_hash_b: hashB,
    last_synced_updated_a: updatedA,
    last_synced_updated_b: updatedB,
    status: "active",
    deleted_a_at: null,
    deleted_b_at: null
  };

  try {
    dbBudget.consume();
    await env.DB.prepare(
      `INSERT INTO event_pairs (
        pair_id, calendar_a_event_id, calendar_b_event_id,
        last_synced_hash_a, last_synced_hash_b,
        last_synced_updated_a, last_synced_updated_b,
        status, last_seen_at, updated_at
      ) VALUES (?, ?, ?, ?, ?, ?, ?, 'active', ?, ?)`
    ).bind(pairId, aId, bId, hashA, hashB, updatedA, updatedB, now, now).run();
  } catch (dbError) {
    await bestEffortRollbackCreatedEvent(accessToken, toCalendar, copied.id, budget);
    throw dbError;
  }

  if (side === "a") stats.createdB++;
  else stats.createdA++;

  addPairToMaps(pairMaps, pair);
  log("info", "event_created_on_other_calendar", { fromCalendar, toCalendar, sourceEventId: event.id, copiedEventId: copied.id });
  return null;
}

async function reconcilePair(
  env: Env,
  accessToken: string,
  config: ReturnType<typeof getConfig>,
  pair: EventPair,
  stats: SyncStats,
  pairMaps: PairMaps,
  budget: ApiBudget,
  dbBudget: ApiBudget,
  outcome: RunOutcome,
  aFullSync: boolean,
  bFullSync: boolean,
  forceVerify: boolean,
  knownEventA?: CalendarEvent | null,
  knownEventB?: CalendarEvent | null
): Promise<void> {
  if (!forceVerify) {
    // Fast-path 1: both sides are known from the change list and nothing changed on an active pair.
    if (
      pair.status === "active" &&
      knownEventA &&
      knownEventB &&
      knownEventA.status !== "cancelled" &&
      knownEventB.status !== "cancelled" &&
      !isSelfDeclined(knownEventA) &&
      !isSelfDeclined(knownEventB)
    ) {
      const [hashA, hashB] = await Promise.all([eventHash(knownEventA), eventHash(knownEventB)]);
      if (hashA === pair.last_synced_hash_a && hashB === pair.last_synced_hash_b) {
        stats.skipped++;
        return;
      }
    }

    // Fast-path 2: only one side appeared in the change list with no syncable field change,
    // and the other calendar ran incremental sync (so any change/delete there would have been returned).
    // Prevents permanent livelock when one calendar falls back to full sync (410) or receives bulk metadata-only updates.
    if (
      pair.status === "active" &&
      knownEventA &&
      knownEventB === undefined &&
      !bFullSync &&
      knownEventA.status !== "cancelled" &&
      !isSelfDeclined(knownEventA)
    ) {
      const hashA = await eventHash(knownEventA);
      if (hashA === pair.last_synced_hash_a) {
        stats.skipped++;
        return;
      }
    }
    if (
      pair.status === "active" &&
      knownEventB &&
      knownEventA === undefined &&
      !aFullSync &&
      knownEventB.status !== "cancelled" &&
      !isSelfDeclined(knownEventB)
    ) {
      const hashB = await eventHash(knownEventB);
      if (hashB === pair.last_synced_hash_b) {
        stats.skipped++;
        return;
      }
    }

    // Fast-path 3: already deleted pair receiving cancelled/declined echoes on one or both sides.
    if (pair.status === "deleted") {
      const knownInactiveA = knownEventA !== undefined && (!knownEventA || knownEventA.status === "cancelled" || isSelfDeclined(knownEventA));
      const knownInactiveB = knownEventB !== undefined && (!knownEventB || knownEventB.status === "cancelled" || isSelfDeclined(knownEventB));
      if (
        (knownInactiveA && knownInactiveB) ||
        (knownInactiveA && knownEventB === undefined) ||
        (knownInactiveB && knownEventA === undefined)
      ) {
        stats.skipped++;
        return;
      }
    }

    // Fast-path 4: delete_recorded pair with delete sync disabled receiving an echo on the already-recorded deleted side.
    if (pair.status === "delete_recorded" && !config.enableDeleteSync) {
      const knownInactiveA = knownEventA !== undefined && (!knownEventA || knownEventA.status === "cancelled" || isSelfDeclined(knownEventA));
      const knownInactiveB = knownEventB !== undefined && (!knownEventB || knownEventB.status === "cancelled" || isSelfDeclined(knownEventB));
      if (
        (knownInactiveA && knownEventB === undefined && pair.deleted_a_at !== null && !bFullSync) ||
        (knownInactiveB && knownEventA === undefined && pair.deleted_b_at !== null && !aFullSync)
      ) {
        stats.skipped++;
        return;
      }
    }
  }

  const neededFetches =
    (knownEventA === undefined && pair.calendar_a_event_id ? 1 : 0) +
    (knownEventB === undefined && pair.calendar_b_event_id ? 1 : 0);

  // Reserve 1 extra fetch for a potential write/delete operation in addition to reads,
  // and 1 D1 query (plus finalize reserve) for potential pair state persistence.
  if (!budget.canAfford(neededFetches + 1) || !dbBudget.canAfford(1 + DB_RESERVE_FOR_FINALIZE)) {
    outcome.partial = true;
    stats.deferred++;
    return;
  }

  const fetchedA = knownEventA === undefined && Boolean(pair.calendar_a_event_id);
  const fetchedB = knownEventB === undefined && Boolean(pair.calendar_b_event_id);

  const [eventA, eventB] = await Promise.all([
    knownEventA !== undefined
      ? Promise.resolve(knownEventA)
      : pair.calendar_a_event_id
        ? getEventOrNull(accessToken, config.calendarAId, pair.calendar_a_event_id, budget)
        : Promise.resolve(null),
    knownEventB !== undefined
      ? Promise.resolve(knownEventB)
      : pair.calendar_b_event_id
        ? getEventOrNull(accessToken, config.calendarBId, pair.calendar_b_event_id, budget)
        : Promise.resolve(null)
  ]);

  const declinedA = Boolean(eventA && eventA.status !== "cancelled" && isSelfDeclined(eventA));
  const declinedB = Boolean(eventB && eventB.status !== "cancelled" && isSelfDeclined(eventB));
  const deletedA = !eventA || eventA.status === "cancelled" || declinedA;
  const deletedB = !eventB || eventB.status === "cancelled" || declinedB;

  // Handle pairs previously marked deleted (e.g. restored from Google Calendar trash or re-accepted invite).
  if (pair.status === "deleted") {
    if (deletedA && deletedB) {
      stats.skipped++;
      return;
    }
    if (!deletedA && deletedB && eventA) {
      if (!shouldSyncEvent(eventA)) {
        stats.skipped++;
        return;
      }
      await recreateMissingSide(env, accessToken, config, pair, "b", eventA, stats, pairMaps, budget, dbBudget, "restored_from_deleted");
      return;
    }
    if (deletedA && !deletedB && eventB) {
      if (!shouldSyncEvent(eventB)) {
        stats.skipped++;
        return;
      }
      await recreateMissingSide(env, accessToken, config, pair, "a", eventB, stats, pairMaps, budget, dbBudget, "restored_from_deleted");
      return;
    }
    // Both sides were restored from trash: fall through to normal reconciliation and reactivate.
  }

  // Handle pairs previously marked delete_recorded (ENABLE_DELETE_SYNC=false).
  if (pair.status === "delete_recorded") {
    if (deletedA && deletedB) {
      await markPairDeleted(env, pair, pairMaps, dbBudget);
      stats.recordedDeletes++;
      return;
    }
    if ((deletedA || deletedB) && !config.enableDeleteSync) {
      await recordOneSidedDelete(env, pair, deletedA, deletedB, pairMaps, dbBudget);
      stats.skipped++;
      return;
    }
    // If both are alive (deleted side restored) or delete sync is now enabled, fall through.
  }

  if (deletedA || deletedB) {
    await handleDeletes(
      env,
      accessToken,
      config,
      pair,
      eventA,
      eventB,
      deletedA,
      deletedB,
      declinedA,
      declinedB,
      fetchedA,
      fetchedB,
      stats,
      pairMaps,
      budget,
      dbBudget,
      outcome
    );
    return;
  }

  const hashA = await eventHash(eventA!);
  const hashB = await eventHash(eventB!);
  const changedA = hashA !== pair.last_synced_hash_a;
  const changedB = hashB !== pair.last_synced_hash_b;

  if (!changedA && !changedB) {
    if (pair.status !== "active") {
      await updatePairSnapshot(env, pair, eventA!, eventB!, pairMaps, dbBudget);
    }
    stats.skipped++;
    return;
  }

  if (changedA && changedB) stats.conflicts++;

  const winner: Side = changedA && changedB
    ? compareUpdated(eventA!.updated, eventB!.updated) >= 0 ? "a" : "b"
    : changedA ? "a" : "b";

  try {
    if (winner === "a") {
      const updatedB = await patchEvent(
        accessToken,
        config.calendarBId,
        pair.calendar_b_event_id!,
        toWritableEvent(eventA!, true),
        budget,
        eventB!.etag
      );
      await updatePairSnapshot(env, pair, eventA!, updatedB, pairMaps, dbBudget);
      stats.updatedB++;
      log("info", "event_updated", { pairId: pair.pair_id, source: "a", target: "b" });
    } else {
      const updatedA = await patchEvent(
        accessToken,
        config.calendarAId,
        pair.calendar_a_event_id!,
        toWritableEvent(eventB!, true),
        budget,
        eventA!.etag
      );
      await updatePairSnapshot(env, pair, updatedA, eventB!, pairMaps, dbBudget);
      stats.updatedA++;
      log("info", "event_updated", { pairId: pair.pair_id, source: "b", target: "a" });
    }
  } catch (error) {
    if (isPreconditionOrRaceError(error)) {
      outcome.retryableFailure = true;
      stats.conflicts++;
      log("warn", "event_update_precondition_conflict", { pairId: pair.pair_id, winner, error: errorMessage(error) });
      return;
    }
    if (isPermanentEventError(error)) {
      stats.errors++;
      log("error", "event_update_permanent_error", { pairId: pair.pair_id, winner, error: errorMessage(error) });
      return;
    }
    throw error;
  }
}

async function recreateMissingSide(
  env: Env,
  accessToken: string,
  config: ReturnType<typeof getConfig>,
  pair: EventPair,
  recreateSide: Side,
  sourceEvent: CalendarEvent,
  stats: SyncStats,
  pairMaps: PairMaps,
  budget: ApiBudget,
  dbBudget: ApiBudget,
  reason: string
): Promise<void> {
  const targetCalendarId = recreateSide === "a" ? config.calendarAId : config.calendarBId;

  let recreated: CalendarEvent;
  try {
    recreated = await createEvent(accessToken, targetCalendarId, toWritableEvent(sourceEvent, false), budget);
  } catch (error) {
    if (isPermanentEventError(error)) {
      stats.errors++;
      log("error", "event_recreate_permanent_error", { pairId: pair.pair_id, recreateSide, reason, error: errorMessage(error) });
      return;
    }
    throw error;
  }

  const eventA = recreateSide === "a" ? recreated : sourceEvent;
  const eventB = recreateSide === "b" ? recreated : sourceEvent;
  try {
    await updatePairAfterRecreate(env, pair, recreateSide, eventA, eventB, pairMaps, dbBudget);
  } catch (dbError) {
    await bestEffortRollbackCreatedEvent(accessToken, targetCalendarId, recreated.id, budget);
    throw dbError;
  }

  if (recreateSide === "a") stats.createdA++;
  else stats.createdB++;

  log("info", "event_recreated", { pairId: pair.pair_id, recreated: recreateSide, reason, newEventId: recreated.id });
}

async function handleDeletes(
  env: Env,
  accessToken: string,
  config: ReturnType<typeof getConfig>,
  pair: EventPair,
  eventA: CalendarEvent | null,
  eventB: CalendarEvent | null,
  deletedA: boolean,
  deletedB: boolean,
  declinedA: boolean,
  declinedB: boolean,
  fetchedA: boolean,
  fetchedB: boolean,
  stats: SyncStats,
  pairMaps: PairMaps,
  budget: ApiBudget,
  dbBudget: ApiBudget,
  outcome: RunOutcome
): Promise<void> {
  if (deletedA && deletedB) {
    await markPairDeleted(env, pair, pairMaps, dbBudget);
    stats.recordedDeletes++;
    return;
  }

  if (!config.enableDeleteSync) {
    await recordOneSidedDelete(env, pair, deletedA, deletedB, pairMaps, dbBudget);
    stats.recordedDeletes++;
    log("info", "delete_recorded_without_propagation", { pairId: pair.pair_id, deletedA, deletedB });
    return;
  }

  if (deletedA && !declinedA && !deletedB && eventB) {
    const changedB = (await eventHash(eventB)) !== pair.last_synced_hash_b;
    if (changedB) {
      let resolvedEventA = eventA;
      if (!hasValidTimestamp(resolvedEventA?.updated) && !fetchedA && pair.calendar_a_event_id) {
        if (!budget.canAfford(2)) {
          outcome.partial = true;
          stats.deferred++;
          return;
        }
        resolvedEventA = await getEventOrNull(accessToken, config.calendarAId, pair.calendar_a_event_id, budget);
      }

      const deleteTimestampA = hasValidTimestamp(resolvedEventA?.updated)
        ? resolvedEventA.updated
        : pair.status === "delete_recorded" && hasValidTimestamp(pair.deleted_a_at)
          ? pair.deleted_a_at
          : null;

      if (deleteTimestampA && hasValidTimestamp(eventB.updated)) {
        if (compareUpdated(deleteTimestampA, eventB.updated) < 0) {
          if (!shouldSyncEvent(eventB)) {
            stats.skipped++;
            return;
          }
          stats.conflicts++;
          await recreateMissingSide(env, accessToken, config, pair, "a", eventB, stats, pairMaps, budget, dbBudget, "newer_update_over_delete");
          return;
        }
      } else {
        log("warn", "delete_conflict_missing_updated_preferring_delete", { pairId: pair.pair_id, deletedSide: "a" });
      }
    }
  }

  if (deletedB && !declinedB && !deletedA && eventA) {
    const changedA = (await eventHash(eventA)) !== pair.last_synced_hash_a;
    if (changedA) {
      let resolvedEventB = eventB;
      if (!hasValidTimestamp(resolvedEventB?.updated) && !fetchedB && pair.calendar_b_event_id) {
        if (!budget.canAfford(2)) {
          outcome.partial = true;
          stats.deferred++;
          return;
        }
        resolvedEventB = await getEventOrNull(accessToken, config.calendarBId, pair.calendar_b_event_id, budget);
      }

      const deleteTimestampB = hasValidTimestamp(resolvedEventB?.updated)
        ? resolvedEventB.updated
        : pair.status === "delete_recorded" && hasValidTimestamp(pair.deleted_b_at)
          ? pair.deleted_b_at
          : null;

      if (deleteTimestampB && hasValidTimestamp(eventA.updated)) {
        if (compareUpdated(deleteTimestampB, eventA.updated) < 0) {
          if (!shouldSyncEvent(eventA)) {
            stats.skipped++;
            return;
          }
          stats.conflicts++;
          await recreateMissingSide(env, accessToken, config, pair, "b", eventA, stats, pairMaps, budget, dbBudget, "newer_update_over_delete");
          return;
        }
      } else {
        log("warn", "delete_conflict_missing_updated_preferring_delete", { pairId: pair.pair_id, deletedSide: "b" });
      }
    }
  }

  if (deletedA && pair.calendar_b_event_id) {
    try {
      await deleteEvent(accessToken, config.calendarBId, pair.calendar_b_event_id, budget, eventB?.etag);
    } catch (error) {
      if (error instanceof GoogleApiError && error.status === 412) {
        outcome.retryableFailure = true;
        stats.conflicts++;
        log("warn", "event_delete_precondition_conflict", { pairId: pair.pair_id, target: "b", error: errorMessage(error) });
        return;
      }
      if (isPermanentEventError(error)) {
        stats.errors++;
        log("error", "event_delete_permanent_error", { pairId: pair.pair_id, target: "b", error: errorMessage(error) });
        return;
      }
      throw error;
    }
    await markPairDeleted(env, pair, pairMaps, dbBudget);
    stats.deletedB++;
    return;
  }

  if (deletedB && pair.calendar_a_event_id) {
    try {
      await deleteEvent(accessToken, config.calendarAId, pair.calendar_a_event_id, budget, eventA?.etag);
    } catch (error) {
      if (error instanceof GoogleApiError && error.status === 412) {
        outcome.retryableFailure = true;
        stats.conflicts++;
        log("warn", "event_delete_precondition_conflict", { pairId: pair.pair_id, target: "a", error: errorMessage(error) });
        return;
      }
      if (isPermanentEventError(error)) {
        stats.errors++;
        log("error", "event_delete_permanent_error", { pairId: pair.pair_id, target: "a", error: errorMessage(error) });
        return;
      }
      throw error;
    }
    await markPairDeleted(env, pair, pairMaps, dbBudget);
    stats.deletedA++;
    return;
  }

  if (eventA && eventB) {
    await updatePairSnapshot(env, pair, eventA, eventB, pairMaps, dbBudget);
  }
}

async function listChangedEvents(
  env: Env,
  accessToken: string,
  calendarId: string,
  range: { timeMin: string; timeMax: string },
  fullSyncIntervalMs: number,
  stats: SyncStats,
  budget: ApiBudget,
  dbBudget: ApiBudget
): Promise<{ events: CalendarEvent[]; nextSyncToken: string; fullSync: boolean }> {
  dbBudget.consume();
  const state = await env.DB.prepare("SELECT sync_token, last_full_sync_at FROM sync_state WHERE calendar_id = ?")
    .bind(calendarId)
    .first<{ sync_token: string | null; last_full_sync_at: string | null }>();

  const fullSyncDue = Boolean(
    fullSyncIntervalMs > 0 &&
    state?.last_full_sync_at &&
    hasValidTimestamp(state.last_full_sync_at) &&
    Date.now() - Date.parse(state.last_full_sync_at) >= fullSyncIntervalMs
  );
  const attemptIncremental = Boolean(state?.sync_token) && !fullSyncDue;

  if (attemptIncremental) {
    try {
      const result = await listAllEvents(
        accessToken,
        calendarId,
        { syncToken: state!.sync_token!, singleEvents: "true", showDeleted: "true" },
        budget
      );
      stats.incrementalSyncs++;
      return { events: result.events, nextSyncToken: result.nextSyncToken, fullSync: false };
    } catch (error) {
      if (!(error instanceof GoogleApiError) || error.status !== 410) throw error;
      log("warn", "sync_token_expired_full_sync_fallback", { calendarId });
      dbBudget.consume();
      await env.DB.prepare("UPDATE sync_state SET sync_token = NULL, updated_at = ? WHERE calendar_id = ?").bind(nowIso(), calendarId).run();
    }
  } else if (fullSyncDue) {
    log("info", "periodic_full_sync_triggered", { calendarId, lastFullSyncAt: state?.last_full_sync_at });
  }

  try {
    const result = await listAllEvents(
      accessToken,
      calendarId,
      {
        timeMin: range.timeMin,
        timeMax: range.timeMax,
        singleEvents: "true",
        showDeleted: "true"
      },
      budget
    );
    stats.fullSyncs++;
    return { events: result.events, nextSyncToken: result.nextSyncToken, fullSync: true };
  } catch (error) {
    if (error instanceof GoogleApiError) {
      throw new GoogleApiError(error.status, `calendarId=${calendarId}; ${error.body}`);
    }
    throw error;
  }
}

async function listAllEvents(
  accessToken: string,
  calendarId: string,
  params: Record<string, string>,
  budget: ApiBudget
): Promise<{ events: CalendarEvent[]; nextSyncToken: string }> {
  const events: CalendarEvent[] = [];
  let pageToken: string | undefined;
  let nextSyncToken: string | undefined;

  do {
    if (pageToken && !budget.canAfford(1)) {
      throw new Error(`subrequest_budget_exceeded_during_list:${calendarId}:events=${events.length}`);
    }
    const url = new URL(`${GOOGLE_CALENDAR_BASE}/calendars/${encodeURIComponent(calendarId)}/events`);
    for (const [key, value] of Object.entries(params)) url.searchParams.set(key, value);
    if (pageToken) url.searchParams.set("pageToken", pageToken);
    url.searchParams.set("maxResults", "2500");

    const response = await googleFetch<EventsListResponse>(accessToken, url.toString(), {}, budget);
    events.push(...(response.items ?? []));
    pageToken = response.nextPageToken;
    nextSyncToken = response.nextSyncToken ?? nextSyncToken;
  } while (pageToken);

  if (!nextSyncToken) {
    throw new Error(`missing_next_sync_token:${calendarId}:events=${events.length}`);
  }
  return { events, nextSyncToken };
}

async function getEventOrNull(
  accessToken: string,
  calendarId: string,
  eventId: string,
  budget: ApiBudget
): Promise<CalendarEvent | null> {
  try {
    return await googleFetch<CalendarEvent>(
      accessToken,
      `${GOOGLE_CALENDAR_BASE}/calendars/${encodeURIComponent(calendarId)}/events/${encodeURIComponent(eventId)}`,
      {},
      budget
    );
  } catch (error) {
    if (error instanceof GoogleApiError && (error.status === 404 || error.status === 410)) return null;
    throw error;
  }
}

async function createEvent(
  accessToken: string,
  calendarId: string,
  event: Partial<CalendarEvent>,
  budget: ApiBudget
): Promise<CalendarEvent> {
  return googleFetch<CalendarEvent>(
    accessToken,
    `${GOOGLE_CALENDAR_BASE}/calendars/${encodeURIComponent(calendarId)}/events`,
    {
      method: "POST",
      body: JSON.stringify(event)
    },
    budget
  );
}

async function patchEvent(
  accessToken: string,
  calendarId: string,
  eventId: string,
  event: Partial<CalendarEvent>,
  budget: ApiBudget,
  expectedEtag?: string
): Promise<CalendarEvent> {
  const headers: Record<string, string> = {};
  if (expectedEtag) headers["if-match"] = expectedEtag;

  return googleFetch<CalendarEvent>(
    accessToken,
    `${GOOGLE_CALENDAR_BASE}/calendars/${encodeURIComponent(calendarId)}/events/${encodeURIComponent(eventId)}`,
    {
      method: "PATCH",
      headers,
      body: JSON.stringify(event)
    },
    budget
  );
}

async function deleteEvent(
  accessToken: string,
  calendarId: string,
  eventId: string,
  budget: ApiBudget,
  expectedEtag?: string
): Promise<void> {
  const headers: Record<string, string> = {};
  if (expectedEtag) headers["if-match"] = expectedEtag;

  try {
    await googleFetch<unknown>(
      accessToken,
      `${GOOGLE_CALENDAR_BASE}/calendars/${encodeURIComponent(calendarId)}/events/${encodeURIComponent(eventId)}`,
      {
        method: "DELETE",
        headers
      },
      budget
    );
  } catch (error) {
    if (error instanceof GoogleApiError && (error.status === 404 || error.status === 410)) {
      log("info", "event_already_deleted", { calendarId, eventId, status: error.status });
      return;
    }
    throw error;
  }
}

async function bestEffortRollbackCreatedEvent(
  accessToken: string,
  calendarId: string,
  eventId: string,
  budget: ApiBudget
): Promise<void> {
  if (!budget.canAfford(1)) {
    log("warn", "rollback_skipped_no_budget", { calendarId, eventId });
    return;
  }
  try {
    await deleteEvent(accessToken, calendarId, eventId, budget);
    log("warn", "rolled_back_orphan_created_event", { calendarId, eventId });
  } catch (rollbackError) {
    log("error", "rollback_created_event_failed", { calendarId, eventId, error: errorMessage(rollbackError) });
  }
}

async function googleFetch<T>(
  accessToken: string,
  url: string,
  init: RequestInit = {},
  budget?: ApiBudget
): Promise<T> {
  const headers = new Headers(init.headers);
  headers.set("authorization", `Bearer ${accessToken}`);
  headers.set("content-type", "application/json; charset=utf-8");

  const response = await fetchWithRetry(
    url,
    {
      ...init,
      headers
    },
    4,
    budget
  );

  if (!response.ok) {
    const body = await response.text();
    throw new GoogleApiError(response.status, body);
  }

  if (response.status === 204) return undefined as T;
  return response.json<T>();
}

async function fetchWithRetry(
  url: string,
  init: RequestInit,
  maxAttempts = 4,
  budget?: ApiBudget
): Promise<Response> {
  let lastResponse: Response | null = null;
  let lastError: unknown;

  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    budget?.consume();
    try {
      const response = await fetch(url, init);
      let shouldRetry = [429, 500, 502, 503, 504].includes(response.status);

      if (!shouldRetry && response.status === 403) {
        const clonedBody = await response.clone().text();
        shouldRetry = isRetryableGoogleError(response.status, clonedBody);
      }

      if (!shouldRetry) return response;

      lastResponse = response;
      if (attempt < maxAttempts) {
        if (budget && !budget.canAfford(1)) {
          log("warn", "google_api_retry_stopped_budget_exhausted", { url: safeUrl(url), status: response.status, attempt });
          break;
        }
        const waitMs = parseRetryAfterMs(response.headers.get("retry-after"))
          ?? Math.min(1000 * 2 ** (attempt - 1), 8000);
        log("warn", "google_api_retry", { url: safeUrl(url), status: response.status, attempt, waitMs });
        await sleep(waitMs);
      }
    } catch (error) {
      lastError = error;
      if (attempt < maxAttempts) {
        if (budget && !budget.canAfford(1)) {
          log("warn", "google_api_network_retry_stopped_budget_exhausted", { url: safeUrl(url), error: errorMessage(error), attempt });
          break;
        }
        const waitMs = Math.min(1000 * 2 ** (attempt - 1), 8000);
        log("warn", "google_api_network_retry", { url: safeUrl(url), error: errorMessage(error), attempt, waitMs });
        await sleep(waitMs);
      }
    }
  }

  if (lastResponse) return lastResponse;
  throw lastError;
}

export function parseRetryAfterMs(headerValue: string | null): number | null {
  if (!headerValue) return null;
  const trimmed = headerValue.trim();
  if (!trimmed) return null;
  const seconds = Number(trimmed);
  if (Number.isFinite(seconds)) {
    if (seconds <= 0) return null;
    return Math.min(Math.round(seconds * 1000), MAX_RETRY_AFTER_MS);
  }
  const dateMs = Date.parse(trimmed);
  if (Number.isFinite(dateMs)) {
    const diff = dateMs - Date.now();
    if (diff <= 0) return null;
    return Math.min(diff, MAX_RETRY_AFTER_MS);
  }
  return null;
}

export function isRetryableGoogleError(status: number, body: string): boolean {
  if ([429, 500, 502, 503, 504].includes(status)) return true;
  if (status === 403 && /rateLimitExceeded|userRateLimitExceeded/i.test(body)) return true;
  return false;
}

export function isPermanentEventError(error: unknown): boolean {
  if (!(error instanceof GoogleApiError)) return false;
  if (error.status === 400) return true;
  if (error.status === 403) {
    return /forbiddenForNonOrganizer|cannotChangeOrganizerOfInstance|cannotModifyAttendee|shared properties can only be changed by the organizer/i.test(error.body);
  }
  return false;
}

function isPreconditionOrRaceError(error: unknown): boolean {
  return error instanceof GoogleApiError && (error.status === 412 || error.status === 404 || error.status === 410);
}

async function getAccessToken(env: Env, budget?: ApiBudget, dbBudget?: ApiBudget): Promise<string> {
  dbBudget?.consume();
  const token = await env.DB.prepare("SELECT access_token, refresh_token, expires_at FROM oauth_tokens WHERE id = ?")
    .bind(TOKEN_ROW_ID)
    .first<StoredToken>();

  if (!token) throw new HttpError(428, "google_oauth_not_configured");
  if (Date.now() < token.expires_at - TOKEN_REFRESH_MARGIN_MS) return token.access_token;
  if (!token.refresh_token) throw new HttpError(428, "google_refresh_token_missing");

  const refreshed = await fetchToken(
    {
      client_id: env.GOOGLE_CLIENT_ID,
      client_secret: env.GOOGLE_CLIENT_SECRET,
      grant_type: "refresh_token",
      refresh_token: token.refresh_token
    },
    budget
  );

  await saveToken(env, { ...refreshed, refresh_token: refreshed.refresh_token ?? token.refresh_token }, dbBudget);
  return refreshed.access_token;
}

async function fetchToken(params: Record<string, string>, budget?: ApiBudget): Promise<GoogleTokenResponse> {
  const body = new URLSearchParams(params);
  const response = await fetchWithRetry(
    GOOGLE_TOKEN_URL,
    {
      method: "POST",
      headers: { "content-type": "application/x-www-form-urlencoded" },
      body
    },
    4,
    budget
  );
  if (!response.ok) throw new HttpError(response.status, await response.text());
  return response.json<GoogleTokenResponse>();
}

async function saveToken(env: Env, token: GoogleTokenResponse, dbBudget?: ApiBudget): Promise<void> {
  const expiresAt = Date.now() + token.expires_in * 1000;
  dbBudget?.consume();
  await env.DB.prepare(
    `INSERT INTO oauth_tokens (id, access_token, refresh_token, expires_at, scope, token_type, updated_at)
     VALUES (?, ?, ?, ?, ?, ?, ?)
     ON CONFLICT(id) DO UPDATE SET
       access_token = excluded.access_token,
       refresh_token = COALESCE(excluded.refresh_token, oauth_tokens.refresh_token),
       expires_at = excluded.expires_at,
       scope = excluded.scope,
       token_type = excluded.token_type,
       updated_at = excluded.updated_at`
  ).bind(TOKEN_ROW_ID, token.access_token, token.refresh_token ?? null, expiresAt, token.scope ?? null, token.token_type ?? null, nowIso()).run();
}

function buildSaveSyncTokenStatement(env: Env, calendarId: string, syncToken: string, fullSync: boolean, now: string): D1PreparedStatement {
  return env.DB.prepare(
    `INSERT INTO sync_state (calendar_id, sync_token, last_full_sync_at, last_incremental_sync_at, updated_at)
     VALUES (?, ?, ?, ?, ?)
     ON CONFLICT(calendar_id) DO UPDATE SET
       sync_token = excluded.sync_token,
       last_full_sync_at = COALESCE(excluded.last_full_sync_at, sync_state.last_full_sync_at),
       last_incremental_sync_at = COALESCE(excluded.last_incremental_sync_at, sync_state.last_incremental_sync_at),
       updated_at = excluded.updated_at`
  ).bind(calendarId, syncToken, fullSync ? now : null, fullSync ? null : now, now);
}

async function finalizeSuccessfulRun(
  env: Env,
  runId: string,
  config: ReturnType<typeof getConfig>,
  aChanges: { nextSyncToken: string; fullSync: boolean },
  bChanges: { nextSyncToken: string; fullSync: boolean },
  stats: SyncStats,
  dbBudget: ApiBudget
): Promise<void> {
  const now = nowIso();
  dbBudget.consume();
  await env.DB.batch([
    buildSaveSyncTokenStatement(env, config.calendarAId, aChanges.nextSyncToken, aChanges.fullSync, now),
    buildSaveSyncTokenStatement(env, config.calendarBId, bChanges.nextSyncToken, bChanges.fullSync, now),
    env.DB.prepare("UPDATE sync_runs SET status = ?, finished_at = ?, message = ?, stats_json = ? WHERE id = ?")
      .bind("success", now, "ok", JSON.stringify(stats), runId)
  ]);
}

async function acquireLock(env: Env, owner: string, dbBudget?: ApiBudget): Promise<boolean> {
  const now = Date.now();
  dbBudget?.consume();
  await env.DB.prepare("DELETE FROM sync_locks WHERE name = ? AND expires_at < ?").bind(LOCK_NAME, now).run();
  try {
    dbBudget?.consume();
    await env.DB.prepare("INSERT INTO sync_locks (name, owner, expires_at) VALUES (?, ?, ?)")
      .bind(LOCK_NAME, owner, now + LOCK_TTL_MS)
      .run();
    return true;
  } catch (error) {
    const message = errorMessage(error);
    if (/UNIQUE constraint failed|PRIMARY KEY constraint failed|SQLITE_CONSTRAINT/i.test(message)) {
      return false;
    }
    throw error;
  }
}

async function releaseLock(env: Env, owner: string, dbBudget?: ApiBudget): Promise<void> {
  dbBudget?.consume();
  await env.DB.prepare("DELETE FROM sync_locks WHERE name = ? AND owner = ?").bind(LOCK_NAME, owner).run();
}

async function loadPairMapsForEvents(
  env: Env,
  aEvents: CalendarEvent[],
  bEvents: CalendarEvent[],
  dbBudget: ApiBudget
): Promise<{ pairMaps: PairMaps; expandedCancelledPairs: EventPair[] }> {
  const maps: PairMaps = {
    byA: new Map(),
    byB: new Map(),
    byId: new Map()
  };

  const aIds = [...new Set(aEvents.map((e) => e.id).filter(Boolean))];
  const bIds = [...new Set(bEvents.map((e) => e.id).filter(Boolean))];

  const lookupStatements: D1PreparedStatement[] = [];
  for (let i = 0; i < aIds.length; i += D1_IN_CHUNK_SIZE) {
    const chunk = aIds.slice(i, i + D1_IN_CHUNK_SIZE);
    const placeholders = chunk.map(() => "?").join(", ");
    lookupStatements.push(
      env.DB.prepare(`SELECT * FROM event_pairs WHERE calendar_a_event_id IN (${placeholders})`).bind(...chunk)
    );
  }

  for (let i = 0; i < bIds.length; i += D1_IN_CHUNK_SIZE) {
    const chunk = bIds.slice(i, i + D1_IN_CHUNK_SIZE);
    const placeholders = chunk.map(() => "?").join(", ");
    lookupStatements.push(
      env.DB.prepare(`SELECT * FROM event_pairs WHERE calendar_b_event_id IN (${placeholders})`).bind(...chunk)
    );
  }

  for (let i = 0; i < lookupStatements.length; i += D1_BATCH_CHUNK_SIZE) {
    const batchSlice = lookupStatements.slice(i, i + D1_BATCH_CHUNK_SIZE);
    dbBudget.consume();
    const results = await env.DB.batch<EventPair>(batchSlice);
    for (const res of results) {
      for (const pair of res.results) addPairToMaps(maps, pair);
    }
  }

  // When a recurring master event is deleted, Google incremental sync with singleEvents=true
  // may return only the cancelled master ID without individual cancelled instance IDs (<masterId>_<time>).
  // Use a binary index range (>= "<id>_" AND < "<id>`") instead of LIKE so SQLite uses INDEX SEARCH
  // and never hits SQLITE_MAX_LIKE_PATTERN_LENGTH (50 bytes) on long event IDs.
  const expandedMap = new Map<string, EventPair>();
  const prefixStatements: D1PreparedStatement[] = [];

  for (const event of aEvents) {
    if (event.status !== "cancelled" || !event.id || maps.byA.has(event.id) || isRecurringInstanceId(event.id)) continue;
    prefixStatements.push(
      env.DB.prepare(
        "SELECT * FROM event_pairs WHERE calendar_a_event_id >= ? AND calendar_a_event_id < ? AND status != 'deleted'"
      ).bind(`${event.id}_`, `${event.id}\``)
    );
  }

  for (const event of bEvents) {
    if (event.status !== "cancelled" || !event.id || maps.byB.has(event.id) || isRecurringInstanceId(event.id)) continue;
    prefixStatements.push(
      env.DB.prepare(
        "SELECT * FROM event_pairs WHERE calendar_b_event_id >= ? AND calendar_b_event_id < ? AND status != 'deleted'"
      ).bind(`${event.id}_`, `${event.id}\``)
    );
  }

  for (let i = 0; i < prefixStatements.length; i += D1_BATCH_CHUNK_SIZE) {
    const batchSlice = prefixStatements.slice(i, i + D1_BATCH_CHUNK_SIZE);
    dbBudget.consume();
    const results = await env.DB.batch<EventPair>(batchSlice);
    for (const res of results) {
      for (const pair of res.results) {
        addPairToMaps(maps, pair);
        expandedMap.set(pair.pair_id, pair);
      }
    }
  }

  return { pairMaps: maps, expandedCancelledPairs: [...expandedMap.values()] };
}

function isRecurringInstanceId(eventId: string): boolean {
  return RECURRING_INSTANCE_SUFFIX_RE.test(eventId);
}

function addPairToMaps(maps: PairMaps, pair: EventPair): void {
  maps.byId.set(pair.pair_id, pair);
  if (pair.calendar_a_event_id) maps.byA.set(pair.calendar_a_event_id, pair);
  if (pair.calendar_b_event_id) maps.byB.set(pair.calendar_b_event_id, pair);
}

function replacePairInMaps(maps: PairMaps, oldPair: EventPair, updatedPair: EventPair): void {
  if (oldPair.calendar_a_event_id && oldPair.calendar_a_event_id !== updatedPair.calendar_a_event_id) {
    maps.byA.delete(oldPair.calendar_a_event_id);
  }
  if (oldPair.calendar_b_event_id && oldPair.calendar_b_event_id !== updatedPair.calendar_b_event_id) {
    maps.byB.delete(oldPair.calendar_b_event_id);
  }
  addPairToMaps(maps, updatedPair);
}

function eventMapById(events: CalendarEvent[]): Map<string, CalendarEvent> {
  const map = new Map<string, CalendarEvent>();
  for (const event of events) {
    map.set(event.id, event);
  }
  return map;
}

async function markPairDeleted(env: Env, pair: EventPair, pairMaps: PairMaps, dbBudget: ApiBudget): Promise<void> {
  const now = nowIso();
  dbBudget.consume();
  await env.DB.prepare(
    "UPDATE event_pairs SET status = 'deleted', deleted_a_at = COALESCE(deleted_a_at, ?), deleted_b_at = COALESCE(deleted_b_at, ?), last_seen_at = ?, updated_at = ? WHERE pair_id = ?"
  ).bind(now, now, now, now, pair.pair_id).run();

  const updated: EventPair = {
    ...pair,
    status: "deleted",
    deleted_a_at: pair.deleted_a_at ?? now,
    deleted_b_at: pair.deleted_b_at ?? now
  };
  replacePairInMaps(pairMaps, pair, updated);
}

async function recordOneSidedDelete(
  env: Env,
  pair: EventPair,
  deletedA: boolean,
  deletedB: boolean,
  pairMaps: PairMaps,
  dbBudget: ApiBudget
): Promise<void> {
  const now = nowIso();
  dbBudget.consume();
  await env.DB.prepare(
    `UPDATE event_pairs
     SET status = ?, deleted_a_at = CASE WHEN ? THEN COALESCE(deleted_a_at, ?) ELSE deleted_a_at END,
         deleted_b_at = CASE WHEN ? THEN COALESCE(deleted_b_at, ?) ELSE deleted_b_at END,
         last_seen_at = ?, updated_at = ?
     WHERE pair_id = ?`
  ).bind("delete_recorded", deletedA ? 1 : 0, now, deletedB ? 1 : 0, now, now, now, pair.pair_id).run();

  const updated: EventPair = {
    ...pair,
    status: "delete_recorded",
    deleted_a_at: deletedA ? (pair.deleted_a_at ?? now) : pair.deleted_a_at,
    deleted_b_at: deletedB ? (pair.deleted_b_at ?? now) : pair.deleted_b_at
  };
  replacePairInMaps(pairMaps, pair, updated);
}

async function updatePairSnapshot(
  env: Env,
  pair: EventPair,
  eventA: CalendarEvent,
  eventB: CalendarEvent,
  pairMaps: PairMaps,
  dbBudget: ApiBudget
): Promise<void> {
  const now = nowIso();
  const [hashA, hashB] = await Promise.all([eventHash(eventA), eventHash(eventB)]);
  dbBudget.consume();
  await env.DB.prepare(
    `UPDATE event_pairs
     SET last_synced_hash_a = ?, last_synced_hash_b = ?,
         last_synced_updated_a = ?, last_synced_updated_b = ?,
         status = 'active',
         deleted_a_at = NULL,
         deleted_b_at = NULL,
         last_seen_at = ?, updated_at = ?
     WHERE pair_id = ?`
  ).bind(
    hashA,
    hashB,
    eventA.updated ?? null,
    eventB.updated ?? null,
    now,
    now,
    pair.pair_id
  ).run();

  const updated: EventPair = {
    ...pair,
    last_synced_hash_a: hashA,
    last_synced_hash_b: hashB,
    last_synced_updated_a: eventA.updated ?? null,
    last_synced_updated_b: eventB.updated ?? null,
    status: "active",
    deleted_a_at: null,
    deleted_b_at: null
  };
  replacePairInMaps(pairMaps, pair, updated);
}

async function updatePairAfterRecreate(
  env: Env,
  pair: EventPair,
  recreatedSide: Side,
  eventA: CalendarEvent,
  eventB: CalendarEvent,
  pairMaps: PairMaps,
  dbBudget: ApiBudget
): Promise<void> {
  const now = nowIso();
  const eventIdColumn = recreatedSide === "a" ? "calendar_a_event_id" : "calendar_b_event_id";
  const eventId = recreatedSide === "a" ? eventA.id : eventB.id;
  const [hashA, hashB] = await Promise.all([eventHash(eventA), eventHash(eventB)]);

  dbBudget.consume();
  await env.DB.prepare(
    `UPDATE event_pairs
     SET ${eventIdColumn} = ?,
         last_synced_hash_a = ?, last_synced_hash_b = ?,
         last_synced_updated_a = ?, last_synced_updated_b = ?,
         status = 'active',
         deleted_a_at = NULL,
         deleted_b_at = NULL,
         last_seen_at = ?,
         updated_at = ?
     WHERE pair_id = ?`
  ).bind(
    eventId,
    hashA,
    hashB,
    eventA.updated ?? null,
    eventB.updated ?? null,
    now,
    now,
    pair.pair_id
  ).run();

  const updated: EventPair = {
    ...pair,
    calendar_a_event_id: recreatedSide === "a" ? eventA.id : pair.calendar_a_event_id,
    calendar_b_event_id: recreatedSide === "b" ? eventB.id : pair.calendar_b_event_id,
    last_synced_hash_a: hashA,
    last_synced_hash_b: hashB,
    last_synced_updated_a: eventA.updated ?? null,
    last_synced_updated_b: eventB.updated ?? null,
    status: "active",
    deleted_a_at: null,
    deleted_b_at: null
  };
  replacePairInMaps(pairMaps, pair, updated);
}

async function finishRun(env: Env, runId: string, status: string, message: string, stats: SyncStats, dbBudget?: ApiBudget): Promise<void> {
  dbBudget?.consume();
  await env.DB.prepare("UPDATE sync_runs SET status = ?, finished_at = ?, message = ?, stats_json = ? WHERE id = ?")
    .bind(status, nowIso(), message.slice(0, 1000), JSON.stringify(stats), runId)
    .run();
}

async function cleanupOldSyncRunsIfDue(env: Env, force: boolean, dbBudget?: ApiBudget): Promise<void> {
  const now = new Date();
  const isDailyWindow = now.getUTCHours() === 0 && now.getUTCMinutes() < 5;
  if (!force && !isDailyWindow) return;
  if (dbBudget && !dbBudget.canAfford(2)) return;

  try {
    const cutoff = new Date(now.getTime() - SYNC_RUNS_RETENTION_MS).toISOString();
    dbBudget?.consume();
    await env.DB.prepare("DELETE FROM sync_runs WHERE started_at < ?").bind(cutoff).run();
  } catch (error) {
    log("warn", "sync_runs_cleanup_failed", { error: errorMessage(error) });
  }
}

async function getStatus(env: Env): Promise<Record<string, unknown>> {
  const [states, lock, runs, counts, token] = await Promise.all([
    env.DB.prepare("SELECT * FROM sync_state ORDER BY calendar_id").all(),
    env.DB.prepare("SELECT name, owner, expires_at, created_at FROM sync_locks WHERE name = ?").bind(LOCK_NAME).first(),
    env.DB.prepare("SELECT id, trigger_type, status, started_at, finished_at, message, stats_json FROM sync_runs ORDER BY started_at DESC LIMIT 10").all(),
    env.DB.prepare("SELECT status, COUNT(*) AS count FROM event_pairs GROUP BY status").all(),
    env.DB.prepare("SELECT expires_at, scope, updated_at FROM oauth_tokens WHERE id = ?").bind(TOKEN_ROW_ID).first()
  ]);

  const config = getConfig(env);

  return {
    ok: true,
    calendars: {
      a: config.calendarAId,
      b: config.calendarBId
    },
    syncDays: config.syncDays,
    maxSubrequests: config.maxSubrequests,
    maxDbQueries: config.maxDbQueries,
    enableDeleteSync: config.enableDeleteSync,
    oauthConfigured: Boolean(token),
    oauthToken: token ? { expires_at: token.expires_at, scope: token.scope, updated_at: token.updated_at } : null,
    syncState: states.results,
    lock,
    pairCounts: counts.results,
    recentRuns: runs.results
  };
}

export function isSelfDeclined(event: CalendarEvent): boolean {
  return Boolean(event.attendees?.some((attendee) => attendee.self && attendee.responseStatus === "declined"));
}

export function shouldSyncEvent(event: CalendarEvent): boolean {
  if (event.status === "cancelled") return false;
  if (event.eventType && event.eventType !== "default") return false;
  if (!event.start || !event.end) return false;
  if ((!event.start.date && !event.start.dateTime) || (!event.end.date && !event.end.dateTime)) return false;
  if (isSelfDeclined(event)) return false;
  return true;
}

export function isWithinSyncWindow(event: CalendarEvent, range: { timeMin: string; timeMax: string }): boolean {
  const rangeMin = Date.parse(range.timeMin);
  const rangeMax = Date.parse(range.timeMax);
  const startMs = parseCalendarDateTimeMs(event.start);
  const endMs = parseCalendarDateTimeMs(event.end);
  if (!Number.isFinite(rangeMin) || !Number.isFinite(rangeMax) || !Number.isFinite(startMs) || !Number.isFinite(endMs)) {
    return false;
  }
  return endMs > rangeMin && startMs < rangeMax;
}

function parseCalendarDateTimeMs(value: CalendarDateTime | undefined): number {
  if (!value) return Number.NaN;
  if (value.dateTime) return Date.parse(value.dateTime);
  if (value.date) return Date.parse(`${value.date}T00:00:00Z`);
  return Number.NaN;
}

export function toWritableEvent(event: CalendarEvent, forPatch = false): Partial<CalendarEvent> {
  return {
    summary: event.summary ?? "",
    description: event.description ?? "",
    location: event.location ?? "",
    start: toWritableDateTime(event.start, forPatch),
    end: toWritableDateTime(event.end, forPatch),
    status: event.status === "cancelled" ? undefined : event.status
  };
}

function toWritableDateTime(value: CalendarDateTime | undefined, forPatch: boolean): CalendarDateTime | undefined {
  if (!value) return undefined;
  if (value.date) {
    return forPatch
      ? { date: value.date, dateTime: null, timeZone: null }
      : { date: value.date };
  }
  if (value.dateTime) {
    if (forPatch) {
      return {
        date: null,
        dateTime: value.dateTime,
        timeZone: value.timeZone ?? null
      };
    }
    return value.timeZone
      ? { dateTime: value.dateTime, timeZone: value.timeZone }
      : { dateTime: value.dateTime };
  }
  return undefined;
}

export async function eventHash(event: CalendarEvent): Promise<string> {
  const normalized = eventMatchKey(event);
  const digest = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(normalized));
  return [...new Uint8Array(digest)].map((byte) => byte.toString(16).padStart(2, "0")).join("");
}

export function normalizeDateTime(value: CalendarDateTime | undefined): { date?: string; dateTime?: string } | null {
  if (!value) return null;
  if (value.date) {
    return { date: value.date };
  }
  if (value.dateTime) {
    const ms = Date.parse(value.dateTime);
    return { dateTime: Number.isFinite(ms) ? new Date(ms).toISOString() : value.dateTime };
  }
  return null;
}

export function eventMatchKey(event: CalendarEvent): string {
  return JSON.stringify({
    summary: event.summary ?? "",
    description: event.description ?? "",
    location: event.location ?? "",
    start: normalizeDateTime(event.start),
    end: normalizeDateTime(event.end),
    status: event.status ?? "confirmed"
  });
}

function hasValidTimestamp(value?: string | null): value is string {
  return Boolean(value && Number.isFinite(Date.parse(value)));
}

export function compareUpdated(a?: string, b?: string): number {
  const msA = hasValidTimestamp(a) ? Date.parse(a) : 0;
  const msB = hasValidTimestamp(b) ? Date.parse(b) : 0;
  return msA - msB;
}

export function getConfig(env: Env) {
  if (!env.CALENDAR_A_ID || !env.CALENDAR_B_ID) throw new Error("calendar_ids_required");
  if (env.CALENDAR_A_ID === "primary" || env.CALENDAR_B_ID === "primary") throw new Error("primary_calendar_id_is_not_allowed");
  if (env.CALENDAR_A_ID === env.CALENDAR_B_ID) throw new Error("calendar_ids_must_be_different");

  const syncDays = env.SYNC_DAYS ? Number(env.SYNC_DAYS) : DEFAULT_SYNC_DAYS;
  if (!Number.isFinite(syncDays) || syncDays <= 0) throw new Error("invalid_sync_days");

  const rawMaxSubrequests = env.MAX_SUBREQUESTS ? Number(env.MAX_SUBREQUESTS) : DEFAULT_MAX_SUBREQUESTS;
  if (!Number.isFinite(rawMaxSubrequests) || rawMaxSubrequests < MIN_MAX_SUBREQUESTS) {
    throw new Error("invalid_max_subrequests");
  }

  const rawMaxDbQueries = env.MAX_DB_QUERIES ? Number(env.MAX_DB_QUERIES) : DEFAULT_MAX_DB_QUERIES;
  if (!Number.isFinite(rawMaxDbQueries) || rawMaxDbQueries < MIN_MAX_DB_QUERIES) {
    throw new Error("invalid_max_db_queries");
  }

  const rawFullSyncIntervalDays = env.FULL_SYNC_INTERVAL_DAYS !== undefined
    ? Number(env.FULL_SYNC_INTERVAL_DAYS)
    : DEFAULT_FULL_SYNC_INTERVAL_DAYS;
  if (!Number.isFinite(rawFullSyncIntervalDays) || rawFullSyncIntervalDays < 0) {
    throw new Error("invalid_full_sync_interval_days");
  }

  return {
    calendarAId: env.CALENDAR_A_ID,
    calendarBId: env.CALENDAR_B_ID,
    syncDays,
    maxSubrequests: Math.floor(rawMaxSubrequests),
    maxDbQueries: Math.floor(rawMaxDbQueries),
    fullSyncIntervalMs: rawFullSyncIntervalDays * 24 * 60 * 60 * 1000,
    enableDeleteSync: parseBoolean(env.ENABLE_DELETE_SYNC)
  };
}

export function syncRange(days: number, now: Date = new Date()): { timeMin: string; timeMax: string } {
  // Start 1 day before UTC midnight so all local time zones (e.g. JST 00:00-08:59) are covered.
  const start = new Date(Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), now.getUTCDate() - 1, 0, 0, 0, 0));
  const end = new Date(Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), now.getUTCDate() + days, 0, 0, 0, 0));
  return { timeMin: start.toISOString(), timeMax: end.toISOString() };
}

async function createState(env: Env): Promise<string> {
  const timestamp = Date.now().toString();
  const nonce = crypto.randomUUID();
  const payload = `${timestamp}.${nonce}`;
  const signature = await hmac(env.ADMIN_TOKEN, payload);
  return `${payload}.${signature}`;
}

async function verifyState(env: Env, state: string): Promise<boolean> {
  const parts = state.split(".");
  if (parts.length !== 3) return false;
  const [timestamp, nonce, signature] = parts;
  const age = Date.now() - Number(timestamp);
  if (!Number.isFinite(age) || age < 0 || age > 10 * 60 * 1000) return false;
  const expected = await hmac(env.ADMIN_TOKEN, `${timestamp}.${nonce}`);
  return timingSafeEqual(signature, expected);
}

async function hmac(secret: string, payload: string): Promise<string> {
  const key = await crypto.subtle.importKey("raw", new TextEncoder().encode(secret), { name: "HMAC", hash: "SHA-256" }, false, ["sign"]);
  const signature = await crypto.subtle.sign("HMAC", key, new TextEncoder().encode(payload));
  return [...new Uint8Array(signature)].map((byte) => byte.toString(16).padStart(2, "0")).join("");
}

function timingSafeEqual(a: string, b: string): boolean {
  if (a.length !== b.length) return false;
  let result = 0;
  for (let index = 0; index < a.length; index++) result |= a.charCodeAt(index) ^ b.charCodeAt(index);
  return result === 0;
}

function requireAdmin(request: Request, env: Env): void {
  const authHeader = request.headers.get("authorization");
  const expected = `Bearer ${env.ADMIN_TOKEN}`;
  if (!env.ADMIN_TOKEN || !authHeader || !timingSafeEqual(authHeader, expected)) {
    throw new HttpError(401, "unauthorized");
  }
}

function requireAdminForOauthStart(request: Request, env: Env): void {
  const url = new URL(request.url);
  const token = url.searchParams.get("admin_token");
  if (token && env.ADMIN_TOKEN && timingSafeEqual(token, env.ADMIN_TOKEN)) return;
  requireAdmin(request, env);
}

function emptyStats(): SyncStats {
  return {
    createdA: 0,
    createdB: 0,
    updatedA: 0,
    updatedB: 0,
    deletedA: 0,
    deletedB: 0,
    recordedDeletes: 0,
    skipped: 0,
    conflicts: 0,
    errors: 0,
    deferred: 0,
    fullSyncs: 0,
    incrementalSyncs: 0
  };
}

function parseBoolean(value: string | undefined): boolean {
  return value?.toLowerCase() === "true";
}

function nowIso(): string {
  return new Date().toISOString();
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function json(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body, null, 2), { status, headers: jsonHeaders });
}

function html(body: string): Response {
  return new Response(body, { headers: { "content-type": "text/html; charset=utf-8" } });
}

function log(level: "info" | "warn" | "error", message: string, fields: Record<string, unknown> = {}): void {
  console[level](JSON.stringify({ level, message, time: nowIso(), ...fields }));
}

function safeUrl(url: string): string {
  const parsed = new URL(url);
  parsed.search = "";
  return parsed.toString();
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

export class HttpError extends Error {
  status: number;

  constructor(status: number, message: string) {
    super(message);
    this.status = status;
  }
}

export class GoogleApiError extends Error {
  status: number;
  body: string;

  constructor(status: number, body: string) {
    super(`google_api_error:${status}:${body.slice(0, 300)}`);
    this.status = status;
    this.body = body;
  }
}
