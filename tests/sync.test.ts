import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { DatabaseSync } from "node:sqlite";
import { describe, it, afterEach } from "node:test";
import {
  type CalendarDateTime,
  type CalendarEvent,
  type Env,
  GoogleApiError,
  compareUpdated,
  eventHash,
  eventMatchKey,
  getConfig,
  isPermanentEventError,
  isRetryableGoogleError,
  isWithinSyncWindow,
  normalizeDateTime,
  runSync,
  shouldSyncEvent,
  syncRange,
  toWritableEvent
} from "../src/index.ts";

const MIGRATION_SQL = readFileSync(new URL("../migrations/0001_initial.sql", import.meta.url), "utf8");
const CAL_A = "a@example.com";
const CAL_B = "b@example.com";
const ORIGINAL_FETCH = globalThis.fetch;

afterEach(() => {
  globalThis.fetch = ORIGINAL_FETCH;
});

function createD1FromSqlite(db: DatabaseSync): D1Database {
  const wrapStatement = (sql: string, bound: unknown[] = []) => ({
    bind(...values: unknown[]) {
      return wrapStatement(sql, values);
    },
    async first<T = Record<string, unknown>>(): Promise<T | null> {
      const stmt = db.prepare(sql);
      const row = stmt.get(...(bound as never[])) as T | undefined;
      return row ?? null;
    },
    async all<T = Record<string, unknown>>(): Promise<{ results: T[] }> {
      const stmt = db.prepare(sql);
      const rows = stmt.all(...(bound as never[])) as T[];
      return { results: rows };
    },
    async run(): Promise<{ success: boolean }> {
      const stmt = db.prepare(sql);
      stmt.run(...(bound as never[]));
      return { success: true };
    }
  });

  return {
    prepare(sql: string) {
      return wrapStatement(sql);
    }
  } as unknown as D1Database;
}

function createTestEnv(overrides: Partial<Env> = {}): { env: Env; db: DatabaseSync } {
  const db = new DatabaseSync(":memory:");
  db.exec(MIGRATION_SQL);
  db.prepare(
    `INSERT INTO oauth_tokens (id, access_token, refresh_token, expires_at)
     VALUES ('google', 'test-access-token', 'test-refresh-token', ?)`
  ).run(Date.now() + 60 * 60 * 1000);

  const env: Env = {
    DB: createD1FromSqlite(db),
    ADMIN_TOKEN: "test-admin-token",
    GOOGLE_CLIENT_ID: "client-id",
    GOOGLE_CLIENT_SECRET: "client-secret",
    OAUTH_REDIRECT_URI: "http://localhost:8787/oauth/callback",
    CALENDAR_A_ID: CAL_A,
    CALENDAR_B_ID: CAL_B,
    SYNC_DAYS: "365",
    ENABLE_DELETE_SYNC: "true",
    MAX_SUBREQUESTS: "200",
    ...overrides
  };

  return { env, db };
}

interface StoredCalEvent extends CalendarEvent {
  seq: number;
}

class FakeGoogleCalendarServer {
  calendars = new Map<string, Map<string, StoredCalEvent>>([
    [CAL_A, new Map()],
    [CAL_B, new Map()]
  ]);
  seq = 0;
  idCounter = 0;
  requests: Array<{ method: string; url: string; body?: unknown; headers: Record<string, string> }> = [];

  // Optional hooks for fault injection / behavior simulation
  normalizeCalendarBToUtc = false;
  stripUpdatedOnCancelledList = false;
  stripUpdatedOnCancelledGet = false;
  force410SyncTokens = new Set<string>();
  deleteReturn410ForIds = new Set<string>();
  patchForbiddenForIds = new Set<string>();
  patch412OnceForIds = new Set<string>();
  rateLimit403Once = false;
  private rateLimit403Triggered = false;

  putEvent(calendarId: string, event: CalendarEvent): StoredCalEvent {
    const cal = this.calendars.get(calendarId)!;
    const stored: StoredCalEvent = {
      ...structuredClone(event),
      etag: event.etag ?? `"etag-${++this.seq}"`,
      updated: event.updated ?? new Date(Date.now() + this.seq * 1000).toISOString(),
      status: event.status ?? "confirmed",
      seq: ++this.seq
    };
    cal.set(stored.id, stored);
    return stored;
  }

  cancelEvent(calendarId: string, eventId: string, updated?: string): void {
    const cal = this.calendars.get(calendarId)!;
    const existing = cal.get(eventId);
    if (!existing) throw new Error(`missing_event:${calendarId}:${eventId}`);
    cal.set(eventId, {
      ...existing,
      status: "cancelled",
      updated: updated ?? new Date(Date.now() + (++this.seq) * 1000).toISOString(),
      etag: `"etag-${++this.seq}"`,
      seq: ++this.seq
    });
  }

  restoreEvent(calendarId: string, eventId: string, updated?: string): void {
    const cal = this.calendars.get(calendarId)!;
    const existing = cal.get(eventId);
    if (!existing) throw new Error(`missing_event:${calendarId}:${eventId}`);
    cal.set(eventId, {
      ...existing,
      status: "confirmed",
      updated: updated ?? new Date(Date.now() + (++this.seq) * 1000).toISOString(),
      etag: `"etag-${++this.seq}"`,
      seq: ++this.seq
    });
  }

  private formatEvent(calendarId: string, event: StoredCalEvent, forList: boolean): CalendarEvent {
    const copy: CalendarEvent = structuredClone(event);
    delete (copy as Partial<StoredCalEvent>).seq;

    if (copy.status === "cancelled") {
      if ((forList && this.stripUpdatedOnCancelledList) || (!forList && this.stripUpdatedOnCancelledGet)) {
        delete copy.updated;
      }
      return copy;
    }

    if (calendarId === CAL_B && this.normalizeCalendarBToUtc) {
      if (copy.start?.dateTime) {
        copy.start = { dateTime: new Date(Date.parse(copy.start.dateTime)).toISOString() };
      }
      if (copy.end?.dateTime) {
        copy.end = { dateTime: new Date(Date.parse(copy.end.dateTime)).toISOString() };
      }
    }

    return copy;
  }

  private mergePatchDateTime(existing: CalendarDateTime | undefined, patch: CalendarDateTime | undefined): CalendarDateTime | undefined {
    if (!patch) return existing;
    const merged: Record<string, string | null | undefined> = { ...(existing ?? {}) };
    for (const [key, value] of Object.entries(patch)) {
      if (value === null) {
        delete merged[key];
      } else if (value !== undefined) {
        merged[key] = value;
      }
    }
    if (merged.date && merged.dateTime) {
      throw new Error("Invalid start time.");
    }
    return merged as CalendarDateTime;
  }

  install(): void {
    globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit): Promise<Response> => {
      const urlStr = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      const url = new URL(urlStr);
      const method = (init?.method ?? "GET").toUpperCase();
      const headersObj: Record<string, string> = {};
      if (init?.headers) {
        new Headers(init.headers).forEach((value, key) => {
          headersObj[key.toLowerCase()] = value;
        });
      }
      const parsedBody = typeof init?.body === "string" ? JSON.parse(init.body) : undefined;
      this.requests.push({ method, url: urlStr, body: parsedBody, headers: headersObj });

      if (this.rateLimit403Once && !this.rateLimit403Triggered) {
        this.rateLimit403Triggered = true;
        return new Response(
          JSON.stringify({
            error: {
              code: 403,
              message: "Rate Limit Exceeded",
              errors: [{ domain: "usageLimits", reason: "rateLimitExceeded", message: "Rate Limit Exceeded" }]
            }
          }),
          { status: 403, headers: { "content-type": "application/json", "retry-after": "0" } }
        );
      }

      const match = url.pathname.match(/^\/calendar\/v3\/calendars\/([^/]+)\/events(?:\/([^/]+))?$/);
      if (!match) {
        return new Response(JSON.stringify({ error: "not_found" }), { status: 404 });
      }

      const calendarId = decodeURIComponent(match[1]);
      const eventId = match[2] ? decodeURIComponent(match[2]) : undefined;
      const cal = this.calendars.get(calendarId);
      if (!cal) {
        return new Response(JSON.stringify({ error: "calendar_not_found" }), { status: 404 });
      }

      // LIST
      if (method === "GET" && !eventId) {
        const syncToken = url.searchParams.get("syncToken");
        if (syncToken && this.force410SyncTokens.has(syncToken)) {
          return new Response(JSON.stringify({ error: { code: 410, message: "Sync token is no longer valid" } }), { status: 410 });
        }

        const timeMin = url.searchParams.get("timeMin");
        const timeMax = url.searchParams.get("timeMax");
        let items = [...cal.values()];

        if (syncToken) {
          const sinceSeq = Number(syncToken.split(":sync-")[1]);
          items = items.filter((item) => item.seq > sinceSeq);
        } else if (timeMin && timeMax) {
          const minMs = Date.parse(timeMin);
          const maxMs = Date.parse(timeMax);
          items = items.filter((item) => {
            if (item.status === "cancelled") return true;
            const startMs = item.start?.dateTime ? Date.parse(item.start.dateTime) : Date.parse(`${item.start?.date}T00:00:00Z`);
            const endMs = item.end?.dateTime ? Date.parse(item.end.dateTime) : Date.parse(`${item.end?.date}T00:00:00Z`);
            return endMs > minMs && startMs < maxMs;
          });
        }

        const nextSyncToken = `${calendarId}:sync-${this.seq}`;
        return new Response(
          JSON.stringify({
            items: items.map((item) => this.formatEvent(calendarId, item, true)),
            nextSyncToken
          }),
          { status: 200, headers: { "content-type": "application/json" } }
        );
      }

      // GET single
      if (method === "GET" && eventId) {
        const existing = cal.get(eventId);
        if (!existing) {
          return new Response(JSON.stringify({ error: { code: 404, message: "Not Found" } }), { status: 404 });
        }
        return new Response(JSON.stringify(this.formatEvent(calendarId, existing, false)), {
          status: 200,
          headers: { "content-type": "application/json" }
        });
      }

      // POST create
      if (method === "POST" && !eventId) {
        const newId = `${calendarId === CAL_A ? "a" : "b"}-gen-${++this.idCounter}`;
        const created = this.putEvent(calendarId, {
          id: newId,
          summary: parsedBody.summary,
          description: parsedBody.description,
          location: parsedBody.location,
          start: parsedBody.start,
          end: parsedBody.end,
          status: parsedBody.status ?? "confirmed"
        });
        return new Response(JSON.stringify(this.formatEvent(calendarId, created, false)), {
          status: 200,
          headers: { "content-type": "application/json" }
        });
      }

      // PATCH update
      if (method === "PATCH" && eventId) {
        if (this.patchForbiddenForIds.has(eventId)) {
          return new Response(
            JSON.stringify({
              error: {
                code: 403,
                message: "Shared properties can only be changed by the organizer of the event.",
                errors: [{ domain: "calendar", reason: "forbiddenForNonOrganizer" }]
              }
            }),
            { status: 403, headers: { "content-type": "application/json" } }
          );
        }

        const existing = cal.get(eventId);
        if (!existing || existing.status === "cancelled") {
          return new Response(JSON.stringify({ error: { code: 404, message: "Not Found" } }), { status: 404 });
        }

        if (this.patch412OnceForIds.has(eventId)) {
          this.patch412OnceForIds.delete(eventId);
          // Simulate concurrent edit right before PATCH arrived
          this.putEvent(calendarId, {
            ...existing,
            summary: `${existing.summary} (concurrent)`,
            updated: new Date(Date.now() + 60_000).toISOString()
          });
          return new Response(JSON.stringify({ error: { code: 412, message: "Precondition Failed" } }), { status: 412 });
        }

        const ifMatch = headersObj["if-match"];
        if (ifMatch && existing.etag && ifMatch !== existing.etag) {
          return new Response(JSON.stringify({ error: { code: 412, message: "Precondition Failed" } }), { status: 412 });
        }

        try {
          const mergedStart = this.mergePatchDateTime(existing.start, parsedBody.start);
          const mergedEnd = this.mergePatchDateTime(existing.end, parsedBody.end);
          const updated = this.putEvent(calendarId, {
            ...existing,
            summary: parsedBody.summary ?? existing.summary,
            description: parsedBody.description ?? existing.description,
            location: parsedBody.location ?? existing.location,
            start: mergedStart,
            end: mergedEnd,
            status: parsedBody.status ?? existing.status
          });
          return new Response(JSON.stringify(this.formatEvent(calendarId, updated, false)), {
            status: 200,
            headers: { "content-type": "application/json" }
          });
        } catch (error) {
          return new Response(
            JSON.stringify({ error: { code: 400, message: error instanceof Error ? error.message : "Bad Request" } }),
            { status: 400, headers: { "content-type": "application/json" } }
          );
        }
      }

      // DELETE
      if (method === "DELETE" && eventId) {
        if (this.deleteReturn410ForIds.has(eventId)) {
          return new Response(JSON.stringify({ error: { code: 410, message: "Resource has been deleted" } }), { status: 410 });
        }
        const existing = cal.get(eventId);
        if (!existing || existing.status === "cancelled") {
          return new Response(JSON.stringify({ error: { code: 410, message: "Resource has been deleted" } }), { status: 410 });
        }
        this.cancelEvent(calendarId, eventId);
        return new Response(null, { status: 204 });
      }

      return new Response("unsupported", { status: 405 });
    }) as typeof fetch;
  }
}

function futureIso(daysFromNow: number, hours = 10): string {
  const date = new Date(Date.now() + daysFromNow * 24 * 60 * 60 * 1000);
  date.setUTCHours(hours, 0, 0, 0);
  return date.toISOString();
}

function futureDateStr(daysFromNow: number): string {
  const date = new Date(Date.now() + daysFromNow * 24 * 60 * 60 * 1000);
  return date.toISOString().slice(0, 10);
}

describe("pure helper validation", () => {
  it("normalizes dateTime across offsets and ignores timeZone presence", async () => {
    const evA: CalendarEvent = {
      id: "1",
      summary: "Standup",
      start: { dateTime: "2026-06-01T10:00:00+09:00", timeZone: "Asia/Tokyo" },
      end: { dateTime: "2026-06-01T10:30:00+09:00", timeZone: "Asia/Tokyo" }
    };
    const evB: CalendarEvent = {
      id: "2",
      summary: "Standup",
      start: { dateTime: "2026-06-01T01:00:00Z" },
      end: { dateTime: "2026-06-01T01:30:00.000Z" }
    };

    assert.deepEqual(normalizeDateTime(evA.start), normalizeDateTime(evB.start));
    assert.equal(eventMatchKey(evA), eventMatchKey(evB));
    assert.equal(await eventHash(evA), await eventHash(evB));
  });

  it("nulls opposite date/dateTime fields only on PATCH payloads", () => {
    const allDay: CalendarEvent = {
      id: "1",
      summary: "Holiday",
      start: { date: "2026-06-01" },
      end: { date: "2026-06-02" }
    };
    const timed: CalendarEvent = {
      id: "2",
      summary: "Meeting",
      start: { dateTime: "2026-06-01T10:00:00+09:00", timeZone: "Asia/Tokyo" },
      end: { dateTime: "2026-06-01T11:00:00+09:00", timeZone: "Asia/Tokyo" }
    };

    assert.deepEqual(toWritableEvent(allDay, false).start, { date: "2026-06-01" });
    assert.deepEqual(toWritableEvent(allDay, true).start, { date: "2026-06-01", dateTime: null, timeZone: null });
    assert.deepEqual(toWritableEvent(timed, false).start, { dateTime: "2026-06-01T10:00:00+09:00", timeZone: "Asia/Tokyo" });
    assert.deepEqual(toWritableEvent(timed, true).start, { date: null, dateTime: "2026-06-01T10:00:00+09:00", timeZone: "Asia/Tokyo" });
  });

  it("filters special eventTypes and self-declined invitations", () => {
    const base: CalendarEvent = {
      id: "1",
      summary: "Normal",
      start: { dateTime: futureIso(5, 10) },
      end: { dateTime: futureIso(5, 11) }
    };
    assert.equal(shouldSyncEvent(base), true);
    assert.equal(shouldSyncEvent({ ...base, eventType: "default" }), true);
    assert.equal(shouldSyncEvent({ ...base, eventType: "birthday" }), false);
    assert.equal(shouldSyncEvent({ ...base, eventType: "workingLocation" }), false);
    assert.equal(shouldSyncEvent({ ...base, eventType: "outOfOffice" }), false);
    assert.equal(shouldSyncEvent({ ...base, attendees: [{ self: true, responseStatus: "declined" }] }), false);
    assert.equal(shouldSyncEvent({ ...base, attendees: [{ self: false, responseStatus: "declined" }] }), true);
  });

  it("covers JST 00:00-08:59 in syncRange and validates window boundaries", () => {
    const now = new Date("2026-06-01T01:00:00Z"); // 2026-06-01 10:00 JST
    const range = syncRange(365, now);
    // 2026-06-01 00:30 JST == 2026-05-31 15:30 UTC
    const jstEarlyMorning: CalendarEvent = {
      id: "jst",
      start: { dateTime: "2026-06-01T00:30:00+09:00" },
      end: { dateTime: "2026-06-01T01:00:00+09:00" }
    };
    const farFuture: CalendarEvent = {
      id: "future",
      start: { dateTime: "2028-06-01T10:00:00Z" },
      end: { dateTime: "2028-06-01T11:00:00Z" }
    };
    assert.equal(isWithinSyncWindow(jstEarlyMorning, range), true);
    assert.equal(isWithinSyncWindow(farFuture, range), false);
  });

  it("classifies Google 403 rate limits vs permanent errors", () => {
    assert.equal(isRetryableGoogleError(403, '{"reason":"rateLimitExceeded"}'), true);
    assert.equal(isRetryableGoogleError(403, '{"reason":"userRateLimitExceeded"}'), true);
    assert.equal(isRetryableGoogleError(403, '{"reason":"forbiddenForNonOrganizer"}'), false);
    assert.equal(isPermanentEventError(new GoogleApiError(403, '{"reason":"rateLimitExceeded"}')), false);
    assert.equal(isPermanentEventError(new GoogleApiError(403, '{"reason":"forbiddenForNonOrganizer"}')), true);
    assert.equal(isPermanentEventError(new GoogleApiError(400, "Invalid start time.")), true);
    assert.equal(isPermanentEventError(new GoogleApiError(429, "Too many requests")), false);
  });

  it("validates getConfig constraints and compareUpdated with invalid timestamps", () => {
    const { env } = createTestEnv();
    assert.throws(() => getConfig({ ...env, CALENDAR_B_ID: CAL_A }), /calendar_ids_must_be_different/);
    assert.throws(() => getConfig({ ...env, CALENDAR_A_ID: "primary" }), /primary_calendar_id_is_not_allowed/);
    assert.throws(() => getConfig({ ...env, SYNC_DAYS: "0" }), /invalid_sync_days/);
    assert.throws(() => getConfig({ ...env, MAX_SUBREQUESTS: "5" }), /invalid_max_subrequests/);
    assert.equal(compareUpdated(undefined, "2026-06-01T00:00:00Z") < 0, true);
    assert.equal(compareUpdated("invalid", "invalid"), 0);
  });
});

describe("end-to-end sync consistency scenarios", () => {
  it("handles restoring a deleted event from Google Calendar trash without UNIQUE crash or duplication", async () => {
    const { env, db } = createTestEnv();
    const api = new FakeGoogleCalendarServer();
    api.install();

    api.putEvent(CAL_A, {
      id: "a-1",
      summary: "Important Meeting",
      start: { dateTime: futureIso(3, 10) },
      end: { dateTime: futureIso(3, 11) }
    });

    // 1. Initial sync copies A -> B
    const r1 = await runSync(env, "manual");
    assert.equal(r1.ok, true);
    assert.equal(r1.stats?.createdB, 1);
    assert.equal(api.calendars.get(CAL_B)!.size, 1);

    // 2. Delete on A -> sync deletes B and marks pair deleted
    api.cancelEvent(CAL_A, "a-1");
    const r2 = await runSync(env, "manual");
    assert.equal(r2.ok, true);
    assert.equal(r2.stats?.deletedB, 1);

    const deletedPair = db.prepare("SELECT * FROM event_pairs WHERE calendar_a_event_id = 'a-1'").get() as Record<string, unknown>;
    assert.equal(deletedPair.status, "deleted");

    // 3. Restore a-1 from trash on A (same event id!)
    api.restoreEvent(CAL_A, "a-1");
    const r3 = await runSync(env, "manual");
    assert.equal(r3.ok, true);
    assert.equal(r3.stats?.createdB, 1);

    const pairs = db.prepare("SELECT * FROM event_pairs").all() as Array<Record<string, unknown>>;
    assert.equal(pairs.length, 1);
    assert.equal(pairs[0].status, "active");
    assert.equal(pairs[0].calendar_a_event_id, "a-1");
    assert.notEqual(pairs[0].calendar_b_event_id, deletedPair.calendar_b_event_id);

    // 4. Next incremental sync must not duplicate
    const r4 = await runSync(env, "manual");
    assert.equal(r4.ok, true);
    assert.equal(r4.stats?.createdA, 0);
    assert.equal(r4.stats?.createdB, 0);
    const activeB = [...api.calendars.get(CAL_B)!.values()].filter((e) => e.status !== "cancelled");
    assert.equal(activeB.length, 1);
  });

  it("handles ENABLE_DELETE_SYNC=false (delete_recorded) followed by editing remaining side and 410 full sync without UNIQUE crash", async () => {
    const { env, db } = createTestEnv({ ENABLE_DELETE_SYNC: "false" });
    const api = new FakeGoogleCalendarServer();
    api.install();

    api.putEvent(CAL_A, {
      id: "a-keep",
      summary: "Keep on B",
      start: { dateTime: futureIso(4, 10) },
      end: { dateTime: futureIso(4, 11) }
    });

    await runSync(env, "manual");
    const bId = (db.prepare("SELECT calendar_b_event_id FROM event_pairs WHERE calendar_a_event_id = 'a-keep'").get() as { calendar_b_event_id: string }).calendar_b_event_id;

    // Delete on A -> recorded only
    api.cancelEvent(CAL_A, "a-keep");
    const r2 = await runSync(env, "manual");
    assert.equal(r2.ok, true);
    assert.equal(r2.stats?.recordedDeletes, 1);
    assert.equal(api.calendars.get(CAL_B)!.get(bId)?.status, "confirmed");

    // Edit surviving B event
    const existingB = api.calendars.get(CAL_B)!.get(bId)!;
    api.putEvent(CAL_B, { ...existingB, summary: "Edited on B" });
    const r3 = await runSync(env, "manual");
    assert.equal(r3.ok, true);
    assert.equal(r3.stats?.createdA, 0);
    assert.equal(r3.stats?.createdB, 0);

    // Force 410 Gone full sync on B -> still no crash or resurrection
    const stateB = db.prepare("SELECT sync_token FROM sync_state WHERE calendar_id = ?").get(CAL_B) as { sync_token: string };
    api.force410SyncTokens.add(stateB.sync_token);
    const r4 = await runSync(env, "manual");
    assert.equal(r4.ok, true);
    assert.equal(r4.stats?.fullSyncs, 1);
    assert.equal(r4.stats?.createdA, 0);
    assert.equal(db.prepare("SELECT COUNT(*) AS c FROM event_pairs").get()?.c, 1);
  });

  it("converts all-day <-> timed events cleanly via PATCH nulling", async () => {
    const { env, db } = createTestEnv();
    const api = new FakeGoogleCalendarServer();
    api.install();

    api.putEvent(CAL_A, {
      id: "a-allday",
      summary: "Conference",
      start: { date: futureDateStr(5) },
      end: { date: futureDateStr(6) }
    });

    await runSync(env, "manual");
    const bId = (db.prepare("SELECT calendar_b_event_id FROM event_pairs WHERE calendar_a_event_id = 'a-allday'").get() as { calendar_b_event_id: string }).calendar_b_event_id;
    assert.equal(api.calendars.get(CAL_B)!.get(bId)?.start?.date, futureDateStr(5));

    // Change A from all-day -> timed
    api.putEvent(CAL_A, {
      id: "a-allday",
      summary: "Conference",
      start: { dateTime: futureIso(5, 9), timeZone: "Asia/Tokyo" },
      end: { dateTime: futureIso(5, 17), timeZone: "Asia/Tokyo" }
    });
    const r2 = await runSync(env, "manual");
    assert.equal(r2.ok, true);
    assert.equal(r2.stats?.updatedB, 1);
    assert.equal(r2.stats?.errors, 0);
    assert.equal(api.calendars.get(CAL_B)!.get(bId)?.start?.date, undefined);
    assert.equal(api.calendars.get(CAL_B)!.get(bId)?.start?.dateTime, futureIso(5, 9));

    // Change B back from timed -> all-day
    api.putEvent(CAL_B, {
      id: bId,
      summary: "Conference",
      start: { date: futureDateStr(5) },
      end: { date: futureDateStr(6) }
    });
    const r3 = await runSync(env, "manual");
    assert.equal(r3.ok, true);
    assert.equal(r3.stats?.updatedA, 1);
    assert.equal(api.calendars.get(CAL_A)!.get("a-allday")?.start?.dateTime, undefined);
    assert.equal(api.calendars.get(CAL_A)!.get("a-allday")?.start?.date, futureDateStr(5));
  });

  it("avoids ping-pong updates when calendars format timestamps with different offsets/timeZones", async () => {
    const { env } = createTestEnv();
    const api = new FakeGoogleCalendarServer();
    api.normalizeCalendarBToUtc = true;
    api.install();

    api.putEvent(CAL_A, {
      id: "a-tz",
      summary: "TZ Test",
      start: { dateTime: `${futureDateStr(6)}T10:00:00+09:00`, timeZone: "Asia/Tokyo" },
      end: { dateTime: `${futureDateStr(6)}T11:00:00+09:00`, timeZone: "Asia/Tokyo" }
    });

    const r1 = await runSync(env, "manual");
    assert.equal(r1.stats?.createdB, 1);

    // Run 2 receives B's created event as echo formatted in UTC without timeZone
    const r2 = await runSync(env, "manual");
    assert.equal(r2.ok, true);
    assert.equal(r2.stats?.updatedA, 0);
    assert.equal(r2.stats?.updatedB, 0);
    assert.equal(r2.stats?.skipped, 1);
  });

  it("treats DELETE 410 Gone as already deleted and advances syncToken", async () => {
    const { env, db } = createTestEnv();
    const api = new FakeGoogleCalendarServer();
    api.install();

    api.putEvent(CAL_A, {
      id: "a-del410",
      summary: "Race Delete",
      start: { dateTime: futureIso(7, 10) },
      end: { dateTime: futureIso(7, 11) }
    });
    await runSync(env, "manual");
    const bId = (db.prepare("SELECT calendar_b_event_id FROM event_pairs WHERE calendar_a_event_id = 'a-del410'").get() as { calendar_b_event_id: string }).calendar_b_event_id;

    api.cancelEvent(CAL_A, "a-del410");
    api.deleteReturn410ForIds.add(bId);

    const r2 = await runSync(env, "manual");
    assert.equal(r2.ok, true);
    assert.equal(r2.stats?.deletedB, 1);
    assert.equal(r2.stats?.errors, 0);
    assert.equal(db.prepare("SELECT status FROM event_pairs WHERE calendar_a_event_id = 'a-del410'").get()?.status, "deleted");
  });

  it("does not resurrect deleted event when cancelled event omits updated timestamp, but recreates when deleted updated is older", async () => {
    const { env, db } = createTestEnv();
    const api = new FakeGoogleCalendarServer();
    api.stripUpdatedOnCancelledList = true;
    api.stripUpdatedOnCancelledGet = true;
    api.install();

    api.putEvent(CAL_A, {
      id: "a-missing-upd",
      summary: "Original",
      start: { dateTime: futureIso(8, 10) },
      end: { dateTime: futureIso(8, 11) },
      updated: "2026-06-01T10:00:00Z"
    });
    await runSync(env, "manual");
    const bId = (db.prepare("SELECT calendar_b_event_id FROM event_pairs WHERE calendar_a_event_id = 'a-missing-upd'").get() as { calendar_b_event_id: string }).calendar_b_event_id;

    // B edited at 10:05, A deleted at 10:10 (but updated omitted from cancelled payload)
    api.putEvent(CAL_B, {
      ...api.calendars.get(CAL_B)!.get(bId)!,
      summary: "Edited Before Delete",
      updated: "2026-06-01T10:05:00Z"
    });
    api.cancelEvent(CAL_A, "a-missing-upd", "2026-06-01T10:10:00Z");

    const r2 = await runSync(env, "manual");
    assert.equal(r2.ok, true);
    assert.equal(r2.stats?.createdA, 0);
    assert.equal(r2.stats?.deletedB, 1);
    assert.equal(api.calendars.get(CAL_B)!.get(bId)?.status, "cancelled");

    // Now test case where GET returns valid updated timestamp that is OLDER than B's edit
    api.stripUpdatedOnCancelledGet = false;
    api.putEvent(CAL_A, {
      id: "a-valid-upd",
      summary: "Original 2",
      start: { dateTime: futureIso(9, 10) },
      end: { dateTime: futureIso(9, 11) },
      updated: "2026-06-01T10:00:00Z"
    });
    await runSync(env, "manual");
    const bId2 = (db.prepare("SELECT calendar_b_event_id FROM event_pairs WHERE calendar_a_event_id = 'a-valid-upd'").get() as { calendar_b_event_id: string }).calendar_b_event_id;

    // A deleted at 10:05, B edited later at 10:15 -> B should win and recreate A
    api.cancelEvent(CAL_A, "a-valid-upd", "2026-06-01T10:05:00Z");
    api.putEvent(CAL_B, {
      ...api.calendars.get(CAL_B)!.get(bId2)!,
      summary: "Edited After Delete",
      updated: "2026-06-01T10:15:00Z"
    });

    const r3 = await runSync(env, "manual");
    assert.equal(r3.ok, true);
    assert.equal(r3.stats?.createdA, 1);
    assert.equal(r3.stats?.conflicts, 1);
    assert.equal(api.calendars.get(CAL_B)!.get(bId2)?.status, "confirmed");
  });

  it("isolates permanent 403 non-organizer errors so other events and syncToken still succeed", async () => {
    const { env, db } = createTestEnv();
    const api = new FakeGoogleCalendarServer();
    api.install();

    api.putEvent(CAL_A, {
      id: "a-foreign",
      summary: "Foreign Meeting",
      start: { dateTime: futureIso(10, 10) },
      end: { dateTime: futureIso(10, 11) }
    });
    api.putEvent(CAL_A, {
      id: "a-normal",
      summary: "Normal Meeting",
      start: { dateTime: futureIso(11, 10) },
      end: { dateTime: futureIso(11, 11) }
    });
    await runSync(env, "manual");

    const bForeign = (db.prepare("SELECT calendar_b_event_id FROM event_pairs WHERE calendar_a_event_id = 'a-foreign'").get() as { calendar_b_event_id: string }).calendar_b_event_id;
    const bNormal = (db.prepare("SELECT calendar_b_event_id FROM event_pairs WHERE calendar_a_event_id = 'a-normal'").get() as { calendar_b_event_id: string }).calendar_b_event_id;

    // Edit both on B, but A rejects PATCH on a-foreign with 403 forbiddenForNonOrganizer
    api.patchForbiddenForIds.add("a-foreign");
    api.putEvent(CAL_B, { ...api.calendars.get(CAL_B)!.get(bForeign)!, summary: "Edited Foreign" });
    api.putEvent(CAL_B, { ...api.calendars.get(CAL_B)!.get(bNormal)!, summary: "Edited Normal" });

    const beforeToken = (db.prepare("SELECT sync_token FROM sync_state WHERE calendar_id = ?").get(CAL_B) as { sync_token: string }).sync_token;
    const r2 = await runSync(env, "manual");
    const afterToken = (db.prepare("SELECT sync_token FROM sync_state WHERE calendar_id = ?").get(CAL_B) as { sync_token: string }).sync_token;

    assert.equal(r2.ok, true);
    assert.equal(r2.partial, false);
    assert.equal(r2.stats?.errors, 1);
    assert.equal(r2.stats?.updatedA, 1);
    assert.equal(api.calendars.get(CAL_A)!.get("a-normal")?.summary, "Edited Normal");
    assert.notEqual(afterToken, beforeToken);
  });

  it("prevents lost updates on ETag 412 conflict by deferring syncToken and retrying next run", async () => {
    const { env, db } = createTestEnv();
    const api = new FakeGoogleCalendarServer();
    api.install();

    api.putEvent(CAL_A, {
      id: "a-etag",
      summary: "Initial",
      start: { dateTime: futureIso(12, 10) },
      end: { dateTime: futureIso(12, 11) }
    });
    await runSync(env, "manual");
    const bId = (db.prepare("SELECT calendar_b_event_id FROM event_pairs WHERE calendar_a_event_id = 'a-etag'").get() as { calendar_b_event_id: string }).calendar_b_event_id;

    // Edit A; inject a concurrent edit on B right as PATCH arrives -> 412
    api.putEvent(CAL_A, {
      ...api.calendars.get(CAL_A)!.get("a-etag")!,
      summary: "Edited A",
      updated: new Date(Date.now() + 10_000).toISOString()
    });
    api.patch412OnceForIds.add(bId);

    const beforeTokenA = (db.prepare("SELECT sync_token FROM sync_state WHERE calendar_id = ?").get(CAL_A) as { sync_token: string }).sync_token;
    const r2 = await runSync(env, "manual");
    assert.equal(r2.ok, true);
    assert.equal(r2.partial, true);
    assert.equal(
      (db.prepare("SELECT sync_token FROM sync_state WHERE calendar_id = ?").get(CAL_A) as { sync_token: string }).sync_token,
      beforeTokenA
    );

    // Next sync sees both A's edit and B's newer concurrent edit -> B wins without losing concurrent edit
    const r3 = await runSync(env, "manual");
    assert.equal(r3.ok, true);
    assert.equal(r3.partial, false);
    assert.equal(api.calendars.get(CAL_A)!.get("a-etag")?.summary, "Initial (concurrent)");
    assert.equal(api.calendars.get(CAL_B)!.get(bId)?.summary, "Initial (concurrent)");
  });

  it("batches large syncs within MAX_SUBREQUESTS and finishes across runs with zero duplicates", async () => {
    const { env, db } = createTestEnv({ MAX_SUBREQUESTS: "10" });
    const api = new FakeGoogleCalendarServer();
    api.install();

    for (let i = 1; i <= 15; i++) {
      api.putEvent(CAL_A, {
        id: `a-batch-${i}`,
        summary: `Event ${i}`,
        start: { dateTime: futureIso(i, 10) },
        end: { dateTime: futureIso(i, 11) }
      });
    }

    const r1 = await runSync(env, "manual");
    assert.equal(r1.ok, true);
    assert.equal(r1.partial, true);
    assert.ok((r1.stats?.createdB ?? 0) > 0);
    assert.ok((r1.stats?.deferred ?? 0) > 0);
    assert.equal(db.prepare("SELECT sync_token FROM sync_state WHERE calendar_id = ?").get(CAL_A), undefined);

    const r2 = await runSync(env, "manual");
    assert.equal(r2.ok, true);
    assert.equal(r2.partial, false);
    assert.equal(r2.stats?.deferred, 0);
    assert.equal(api.calendars.get(CAL_B)!.size, 15);
    assert.equal(db.prepare("SELECT COUNT(*) AS c FROM event_pairs").get()?.c, 15);
    assert.ok(db.prepare("SELECT sync_token FROM sync_state WHERE calendar_id = ?").get(CAL_A));
  });

  it("skips out-of-window, special eventType, and self-declined events on incremental sync", async () => {
    const { env } = createTestEnv({ SYNC_DAYS: "30" });
    const api = new FakeGoogleCalendarServer();
    api.install();

    await runSync(env, "manual");

    api.putEvent(CAL_A, {
      id: "a-far-future",
      summary: "Next Year Recurrence",
      start: { dateTime: futureIso(400, 10) },
      end: { dateTime: futureIso(400, 11) }
    });
    api.putEvent(CAL_A, {
      id: "a-birthday",
      eventType: "birthday",
      summary: "Birthday",
      start: { date: futureDateStr(5) },
      end: { date: futureDateStr(6) }
    });
    api.putEvent(CAL_A, {
      id: "a-declined",
      summary: "Declined Invite",
      start: { dateTime: futureIso(5, 14) },
      end: { dateTime: futureIso(5, 15) },
      attendees: [{ self: true, responseStatus: "declined" }]
    });
    api.putEvent(CAL_A, {
      id: "a-valid",
      summary: "Valid Event",
      start: { dateTime: futureIso(5, 16) },
      end: { dateTime: futureIso(5, 17) }
    });

    const r2 = await runSync(env, "manual");
    assert.equal(r2.ok, true);
    assert.equal(r2.stats?.createdB, 1);
    assert.equal(api.calendars.get(CAL_B)!.size, 1);
  });

  it("retries Google 403 rateLimitExceeded transparently", async () => {
    const { env } = createTestEnv();
    const api = new FakeGoogleCalendarServer();
    api.rateLimit403Once = true;
    api.install();

    api.putEvent(CAL_A, {
      id: "a-rl",
      summary: "Rate Limited",
      start: { dateTime: futureIso(2, 10) },
      end: { dateTime: futureIso(2, 11) }
    });

    const r1 = await runSync(env, "manual");
    assert.equal(r1.ok, true);
    assert.equal(r1.stats?.createdB, 1);
  });

  it("pairs existing matching events across timezone formats without double-processing", async () => {
    const { env, db } = createTestEnv();
    const api = new FakeGoogleCalendarServer();
    api.install();

    api.putEvent(CAL_A, {
      id: "a-same",
      summary: "Shared Event",
      start: { dateTime: `${futureDateStr(3)}T10:00:00+09:00`, timeZone: "Asia/Tokyo" },
      end: { dateTime: `${futureDateStr(3)}T11:00:00+09:00`, timeZone: "Asia/Tokyo" }
    });
    api.putEvent(CAL_B, {
      id: "b-same",
      summary: "Shared Event",
      start: { dateTime: `${futureDateStr(3)}T01:00:00Z` },
      end: { dateTime: `${futureDateStr(3)}T02:00:00Z` }
    });

    const r1 = await runSync(env, "manual");
    assert.equal(r1.ok, true);
    assert.equal(r1.stats?.createdA, 0);
    assert.equal(r1.stats?.createdB, 0);
    assert.equal(r1.stats?.skipped, 1);
    assert.equal(db.prepare("SELECT COUNT(*) AS c FROM event_pairs").get()?.c, 1);
    // Only the 2 initial list calls should have been made
    assert.equal(api.requests.length, 2);
  });
});
