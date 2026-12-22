// ALI FOREX RADAR - Cloudflare Worker v1.2
// Bindings:
//   KV namespace: ALI_MARKET_DATA
//   Secret: BRIDGE_SECRET
// Cron trigger: */1 * * * *
// NOTE: Cron records each newly closed M15 candle from the latest MT5 snapshot.
// It does not independently calculate BUY/SELL zones. Zone outcome auditing
// must be supplied by the V4 scanner or a zone-aware producer.

const cors = {
  "Access-Control-Allow-Origin": "*",
  "Access-Control-Allow-Methods": "GET,POST,OPTIONS",
  "Access-Control-Allow-Headers": "Content-Type,Authorization",
  "Cache-Control": "no-store"
};

const reply = (data, status = 200) =>
  new Response(JSON.stringify(data), {
    status,
    headers: { ...cors, "Content-Type": "application/json" }
  });

const TIMEFRAMES = ["M5", "M15", "H1", "H4", "D1", "W1", "MN1"];
const AUDIT_TTL = 60 * 60 * 24 * 30;
const MAX_AUDIT_RETURN = 100;

function validCandle(c) {
  if (!c || typeof c !== "object") return false;
  const values = [Number(c.open), Number(c.high), Number(c.low), Number(c.close)];
  return Number(c.time) > 0 &&
    values.every(Number.isFinite) &&
    values.every(v => v > 0) &&
    values[1] >= Math.max(values[0], values[3]) &&
    values[2] <= Math.min(values[0], values[3]) &&
    values[1] >= values[2];
}

function normalizeSymbol(value) {
  return String(value || "").trim().slice(0, 40);
}

async function recordClosedM15(env, market) {
  const rows = Array.isArray(market?.timeframes?.M15)
    ? market.timeframes.M15.filter(validCandle).sort((a, b) => Number(a.time) - Number(b.time))
    : [];

  // MT5 series normally includes the currently-forming candle as the last row.
  // Use the preceding row so an unfinished candle is never treated as closed.
  if (rows.length < 2) return { recorded: false, reason: "not_enough_m15_data" };

  const candle = rows[rows.length - 2];
  const symbol = normalizeSymbol(market.symbol);
  if (!symbol) return { recorded: false, reason: "missing_symbol" };

  const brokerCandleTime = Number(candle.time);
  const receivedMs = market?.received_at ? Date.parse(market.received_at) : NaN;
  const quoteTime = Number(market?.quote_time);
  const rawOffset = Number.isFinite(quoteTime) && Number.isFinite(receivedMs)
    ? quoteTime - receivedMs / 1000 : NaN;
  if (!Number.isFinite(rawOffset) || Math.abs(rawOffset) > 14 * 3600) {
    return { recorded: false, reason: "cannot_determine_broker_utc_offset" };
  }
  const serverUtcOffsetSeconds = Math.round(rawOffset / 900) * 900;
  const stamp = brokerCandleTime - serverUtcOffsetSeconds;
  const dedupeKey = `audit:last-m15:${symbol}`;
  const previousRaw = await env.ALI_MARKET_DATA.get(dedupeKey);
  let previousUtc = NaN;
  if (previousRaw) {
    try {
      const parsed = JSON.parse(previousRaw);
      if (parsed && typeof parsed === "object" && Number.isFinite(Number(parsed.candle_time_utc))) {
        previousUtc = Number(parsed.candle_time_utc);
      } else {
        previousUtc = Number(previousRaw) - serverUtcOffsetSeconds; // migrate legacy broker-clock value
      }
    } catch {
      previousUtc = Number(previousRaw) - serverUtcOffsetSeconds; // migrate legacy broker-clock value
    }
  }

  if (Number.isFinite(previousUtc) && previousUtc >= stamp) {
    return { recorded: false, reason: "already_recorded" };
  }

  const event = {
    type: "M15_CANDLE_CLOSED",
    symbol,
    candle_time: stamp,
    broker_candle_time: brokerCandleTime,
    server_utc_offset_seconds: serverUtcOffsetSeconds,
    recorded_at: new Date().toISOString(),
    open: Number(candle.open),
    high: Number(candle.high),
    low: Number(candle.low),
    close: Number(candle.close),
    tick_volume: Number(candle.tick_volume) || 0,
    spread: Number(candle.spread) || 0,
    bid: market.bid ?? null,
    ask: market.ask ?? null,
    quote_time: Number(market.quote_time) || 0,
    data_received_at: market.received_at || null
  };

  const eventKey = `audit:m15:${symbol}:${stamp}`;
  await env.ALI_MARKET_DATA.put(eventKey, JSON.stringify(event), {
    expirationTtl: AUDIT_TTL
  });
  await env.ALI_MARKET_DATA.put(dedupeKey, JSON.stringify({ candle_time_utc: stamp, server_utc_offset_seconds: serverUtcOffsetSeconds }), {
    expirationTtl: AUDIT_TTL
  });

  return { recorded: true, symbol, candle_time: stamp };
}

async function runAuditSweep(env) {
  if (!env.ALI_MARKET_DATA) throw new Error("kv_not_configured");

  let cursor;
  let scanned = 0;
  let recorded = 0;
  const results = [];

  do {
    const page = await env.ALI_MARKET_DATA.list({
      prefix: "latest:",
      cursor,
      limit: 100
    });

    for (const item of page.keys) {
      scanned++;
      const raw = await env.ALI_MARKET_DATA.get(item.name);
      if (!raw) continue;

      try {
        const market = JSON.parse(raw);
        const result = await recordClosedM15(env, market);
        if (result.recorded) recorded++;
        results.push(result);
      } catch (error) {
        results.push({
          recorded: false,
          symbol: item.name.slice(7),
          reason: String(error?.message || error)
        });
      }
    }

    cursor = page.list_complete ? undefined : page.cursor;
  } while (cursor);

  await env.ALI_MARKET_DATA.put("audit:worker:last_run", JSON.stringify({
    ran_at: new Date().toISOString(),
    scanned_symbols: scanned,
    new_m15_records: recorded
  }), { expirationTtl: AUDIT_TTL });

  return { scanned_symbols: scanned, new_m15_records: recorded, results };
}

export default {
  async fetch(req, env) {
    const url = new URL(req.url);

    if (req.method === "OPTIONS") {
      return new Response(null, { status: 204, headers: cors });
    }

    if (url.pathname === "/health" && req.method === "GET") {
      return reply({
        ok: true,
        service: "ALI Data Bridge",
        version: "1.2",
        mode: "MT5 push + scheduled M15 audit",
        storage: Boolean(env.ALI_MARKET_DATA),
        authentication: Boolean(env.BRIDGE_SECRET),
        cron_required: "*/1 * * * *"
      });
    }

    if (url.pathname === "/mt5" && req.method === "POST") {
      if (!env.BRIDGE_SECRET || env.BRIDGE_SECRET.length < 16) {
        return reply({ ok: false, error: "server_secret_not_configured" }, 503);
      }
      if (req.headers.get("Authorization") !== `Bearer ${env.BRIDGE_SECRET}`) {
        return reply({ ok: false, error: "unauthorized" }, 401);
      }
      if (!env.ALI_MARKET_DATA) {
        return reply({ ok: false, error: "kv_not_configured" }, 503);
      }

      let p;
      try {
        p = await req.json();
      } catch {
        return reply({ ok: false, error: "invalid_json" }, 400);
      }

      if (!p || typeof p.symbol !== "string" || !p.symbol.trim() ||
          !p.timeframes || typeof p.timeframes !== "object") {
        return reply({ ok: false, error: "invalid_payload" }, 400);
      }

      const timeframes = {};
      for (const tf of TIMEFRAMES) {
        const rows = Array.isArray(p.timeframes[tf]) ? p.timeframes[tf] : [];
        timeframes[tf] = rows.filter(validCandle).slice(-150).map(c => ({
          time: Number(c.time),
          open: Number(c.open),
          high: Number(c.high),
          low: Number(c.low),
          close: Number(c.close),
          tick_volume: Number(c.tick_volume) || 0,
          spread: Number(c.spread) || 0
        }));
      }

      const out = {
        source: "mt5",
        symbol: normalizeSymbol(p.symbol),
        server: String(p.server || "").slice(0, 80),
        digits: Number(p.digits) || 0,
        bid: Number.isFinite(Number(p.bid)) ? Number(p.bid) : null,
        ask: Number.isFinite(Number(p.ask)) ? Number(p.ask) : null,
        quote_time: Number(p.quote_time) || 0,
        received_at: new Date().toISOString(),
        timeframes
      };

      if (out.bid !== null && out.ask !== null &&
          (out.bid <= 0 || out.ask <= 0 || out.ask < out.bid)) {
        return reply({ ok: false, error: "invalid_quote" }, 400);
      }

      if (!timeframes.M5.length || !timeframes.M15.length ||
          !timeframes.H1.length || !timeframes.H4.length ||
          !timeframes.D1.length) {
        return reply({ ok: false, error: "required_timeframes_missing" }, 400);
      }

      await env.ALI_MARKET_DATA.put(
        `latest:${out.symbol}`,
        JSON.stringify(out),
        { expirationTtl: 604800 }
      );

      return reply({
        ok: true,
        symbol: out.symbol,
        received_at: out.received_at
      });
    }

    if (url.pathname === "/latest" && req.method === "GET") {
      if (!env.ALI_MARKET_DATA) return reply({ ok: false, error: "kv_not_configured" }, 503);
      const symbol = normalizeSymbol(url.searchParams.get("symbol") || "XAUUSD.m");
      const data = await env.ALI_MARKET_DATA.get(`latest:${symbol}`);
      if (!data) return reply({ ok: false, error: "no_data_yet", symbol }, 404);
      return new Response(data, { headers: { ...cors, "Content-Type": "application/json" } });
    }

    if (url.pathname === "/audit" && req.method === "GET") {
      if (!env.ALI_MARKET_DATA) return reply({ ok: false, error: "kv_not_configured" }, 503);
      const symbol = normalizeSymbol(url.searchParams.get("symbol") || "");
      const prefix = symbol ? `audit:m15:${symbol}:` : "audit:m15:";
      const page = await env.ALI_MARKET_DATA.list({ prefix, limit: 1000 });
      const events = [];
      for (const key of page.keys) {
        const value = await env.ALI_MARKET_DATA.get(key.name);
        if (value) {
          try { events.push(JSON.parse(value)); } catch {}
        }
      }
      events.sort((a, b) => Number(b.candle_time) - Number(a.candle_time));
      const lastRunRaw = await env.ALI_MARKET_DATA.get("audit:worker:last_run");
      const lastErrorRaw = await env.ALI_MARKET_DATA.get("audit:worker:last_error");
      return reply({
        ok: true,
        version: "1.2",
        symbol: symbol || "ALL",
        returned: Math.min(events.length, MAX_AUDIT_RETURN),
        total_in_page: events.length,
        retention_days: 30,
        last_cron_run: lastRunRaw ? JSON.parse(lastRunRaw) : null,
        last_cron_error: lastErrorRaw ? JSON.parse(lastErrorRaw) : null,
        events: events.slice(0, MAX_AUDIT_RETURN)
      });
    }

    if (url.pathname === "/run-audit" && req.method === "POST") {
      if (!env.BRIDGE_SECRET || req.headers.get("Authorization") !== `Bearer ${env.BRIDGE_SECRET}`) {
        return reply({ ok: false, error: "unauthorized" }, 401);
      }
      try {
        return reply({ ok: true, ...(await runAuditSweep(env)) });
      } catch (error) {
        return reply({ ok: false, error: String(error?.message || error) }, 500);
      }
    }

    return reply({ ok: false, error: "not_found" }, 404);
  },

  async scheduled(controller, env, ctx) {
    console.log("ALI_CRON_START", new Date(controller.scheduledTime).toISOString());
    ctx.waitUntil((async () => {
      try {
        const result = await runAuditSweep(env);
        const status = {
          ran_at: new Date().toISOString(),
          scheduled_time: new Date(controller.scheduledTime).toISOString(),
          success: true,
          scanned_symbols: result.scanned_symbols,
          new_m15_records: result.new_m15_records
        };
        await env.ALI_MARKET_DATA.put("audit:worker:last_run", JSON.stringify(status), {
          expirationTtl: AUDIT_TTL
        });
        console.log("ALI_CRON_SUCCESS", JSON.stringify(status));
      } catch (error) {
        const failure = {
          ran_at: new Date().toISOString(),
          scheduled_time: new Date(controller.scheduledTime).toISOString(),
          success: false,
          error: String(error?.message || error)
        };
        try {
          if (env.ALI_MARKET_DATA) {
            await env.ALI_MARKET_DATA.put("audit:worker:last_error", JSON.stringify(failure), {
              expirationTtl: AUDIT_TTL
            });
          }
        } catch (storageError) {
          console.error("ALI_CRON_ERROR_STORAGE_FAILED", String(storageError?.message || storageError));
        }
        console.error("ALI_CRON_FAILED", JSON.stringify(failure));
      }
    })());
  }
};
