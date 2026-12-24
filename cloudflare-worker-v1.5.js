// ALI FOREX RADAR - Cloudflare Worker v1.5
// Bindings:
//   KV namespace: ALI_MARKET_DATA
//   Secret: BRIDGE_SECRET
// Cron trigger: */1 * * * *
// Cron records closed M15 candles and runs the V4.1 zone test/respect/breakout audit server-side.
// Zone calculations below mirror the V4.1 candidate-zone algorithm; no browser is required.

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
    return {
      recorded: false,
      reason: "already_recorded",
      symbol,
      candle_time: stamp,
      candle: {
        open: Number(candle.open), high: Number(candle.high),
        low: Number(candle.low), close: Number(candle.close),
        tick_volume: Number(candle.tick_volume) || 0
      }
    };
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

  return {
    recorded: true,
    symbol,
    candle_time: stamp,
    candle: {
      open: Number(candle.open), high: Number(candle.high),
      low: Number(candle.low), close: Number(candle.close),
      tick_volume: Number(candle.tick_volume) || 0
    }
  };
}


const PAIRS = [
 {symbol:"XAU/USD",mt5:"XAUUSD.m",digits:2,pipSize:.10},
 {symbol:"GBP/JPY",mt5:"GBPJPY.m",digits:3,pipSize:.01},
 {symbol:"GBP/AUD",mt5:"GBPAUD.m",digits:5,pipSize:.0001},
 {symbol:"GBP/USD",mt5:"GBPUSD.m",digits:5,pipSize:.0001},
 {symbol:"AUD/USD",mt5:"AUDUSD.m",digits:5,pipSize:.0001},
 {symbol:"EUR/USD",mt5:"EURUSD.m",digits:5,pipSize:.0001},
 {symbol:"USD/CAD",mt5:"USDCAD.m",digits:5,pipSize:.0001},
 {symbol:"USD/JPY",mt5:"USDJPY.m",digits:3,pipSize:.01}
];
const ZONE_STATE_TTL = AUDIT_TTL;
const ZONE_EVENT_LIMIT = 5000;

function atr(candles, period=14) {
 if(candles.length<period+1)return null;
 const trs=[];
 for(let i=1;i<candles.length;i++){const c=candles[i],p=candles[i-1];trs.push(Math.max(c.high-c.low,Math.abs(c.high-p.close),Math.abs(c.low-p.close)));}
 return trs.slice(-period).reduce((a,b)=>a+b,0)/period;
}
function pivots(cs) {
 const highs=[],lows=[];
 for(let i=2;i<cs.length-2;i++){const c=cs[i];
  if(c.high>cs[i-1].high&&c.high>cs[i-2].high&&c.high>=cs[i+1].high&&c.high>=cs[i+2].high)highs.push(c.high);
  if(c.low<cs[i-1].low&&c.low<cs[i-2].low&&c.low<=cs[i+1].low&&c.low<=cs[i+2].low)lows.push(c.low);
 }
 return {highs,lows};
}
function nearestLevels(candles,price,atrv,tf,pipSize,isGold=false) {
 const recent=candles.slice(-Math.min(candles.length,tf==="D1"?100:180));
 const goldZonePips=isGold&&pipSize?Math.max(30,Math.min(50,Math.max(atrv*.24,price*.00016)/pipSize)):null;
 const width=isGold&&pipSize?pipSize*goldZonePips/2:Math.max(atrv*.12,price*.00008);
 const pv=pivots(recent);
 let lows=pv.lows.filter(v=>v<price-width*.15).sort((a,b)=>b-a);
 let highs=pv.highs.filter(v=>v>price+width*.15).sort((a,b)=>a-b);
 if(!lows.length){const v=recent.slice(-30).map(c=>c.low).filter(v=>v<price-width*.15);if(v.length)lows=[Math.max(...v)];}
 if(!highs.length){const v=recent.slice(-30).map(c=>c.high).filter(v=>v>price+width*.15);if(v.length)highs=[Math.min(...v)];}
 return {
  supports:lows.slice(0,6).map(v=>({lo:v-width,hi:v+width,price:v,tf,estimated:pv.lows.length===0})),
  resistances:highs.slice(0,6).map(v=>({lo:v-width,hi:v+width,price:v,tf,estimated:pv.highs.length===0}))
 };
}
function structureBias(candles) {
 const cs=Array.isArray(candles)?candles.slice(0,-1):[],{highs,lows}=pivots(cs);
 if(highs.length<2||lows.length<2)return "INSUFFICIENT";
 const h1=highs.at(-2),h2=highs.at(-1),l1=lows.at(-2),l2=lows.at(-1);
 return h2>h1&&l2>l1?"BULLISH":h2<h1&&l2<l1?"BEARISH":"MIXED";
}
function ema(values,period) {
 if(values.length<period)return null;
 const k=2/(period+1);let e=values.slice(0,period).reduce((a,b)=>a+b,0)/period;
 for(let i=period;i<values.length;i++)e=values[i]*k+e*(1-k);
 return e;
}
function aggregateDaily(h4) {
 const days=new Map();
 for(const c of h4){
  const day=new Date(Number(c.time)*1000).toISOString().slice(0,10);
  if(!days.has(day))days.set(day,{time:day,open:c.open,high:c.high,low:c.low,close:c.close});
  else{const d=days.get(day);d.high=Math.max(d.high,c.high);d.low=Math.min(d.low,c.low);d.close=c.close;}
 }
 return [...days.values()];
}
function buildAuditZones(market) {
 const p=PAIRS.find(x=>x.mt5===market.symbol);
 if(!p)return null;
 const tf=market.timeframes||{};
 const h1=(tf.H1||[]).filter(validCandle).sort((a,b)=>a.time-b.time);
 const h4=(tf.H4||[]).filter(validCandle).sort((a,b)=>a.time-b.time);
 const m15=(tf.M15||[]).filter(validCandle).sort((a,b)=>a.time-b.time);
 const d1=(tf.D1||[]).filter(validCandle).sort((a,b)=>a.time-b.time);
 if(h1.length<20||h4.length<20||m15.length<5)return null;
 const price=Number.isFinite(Number(market.bid))&&Number.isFinite(Number(market.ask))?(Number(market.bid)+Number(market.ask))/2:m15.at(-1).close;
 const a=atr(h1)||atr(m15);
 if(!a)return null;
 const daily=d1.length?nearestLevels(d1,price,atr(d1)||a,"D1",p.pipSize,p.symbol==="XAU/USD"):nearestLevels(aggregateDaily(h4),price,atr(aggregateDaily(h4))||a,"D1",p.pipSize,p.symbol==="XAU/USD");
 const four=nearestLevels(h4,price,atr(h4)||a,"H4",p.pipSize,p.symbol==="XAU/USD");
 const one=nearestLevels(h1,price,a,"H1",p.pipSize,p.symbol==="XAU/USD");
 const micro=nearestLevels(m15,price,atr(m15)||a,"M15",p.pipSize,false);
 const zones=[
  ...one.supports.map(z=>({...z,side:"BUY"})),...one.resistances.map(z=>({...z,side:"SELL"})),
  ...four.supports.map(z=>({...z,side:"BUY"})),...four.resistances.map(z=>({...z,side:"SELL"})),
  ...daily.supports.map(z=>({...z,side:"BUY"})),...daily.resistances.map(z=>({...z,side:"SELL"})),
  ...micro.supports.map(z=>({...z,side:"BUY"})),...micro.resistances.map(z=>({...z,side:"SELL"}))
 ].map(z=>({...z,id:[z.side,z.tf,Number(z.price).toFixed(p.digits)].join("|")}));
 const close1=h1.map(c=>c.close),close4=h4.map(c=>c.close);
 const e50=ema(close1,50),e200=ema(close1,200),e50h4=ema(close4,50),e200h4=ema(close4,200);
 return {p,zones,price,structureH1:structureBias(h1),structureH4:structureBias(h4),structureD1:structureBias(d1.length?d1:aggregateDaily(h4)),
  trend1:e50===null||e200===null?"INSUFFICIENT":e50>e200?"BULLISH":e50<e200?"BEARISH":"NEUTRAL",
  trend4:e50h4===null||e200h4===null?"INSUFFICIENT":e50h4>e200h4?"BULLISH":e50h4<e200h4?"BEARISH":"NEUTRAL"};
}
async function saveZoneEvent(env,symbol,event) {
 const id=[symbol,event.candle_time,event.zone_id,event.event].join("|");
 await env.ALI_MARKET_DATA.put("audit:zone-event:"+id,JSON.stringify(event),{expirationTtl:ZONE_STATE_TTL});
}
async function runZoneAudit(env,market,candle,utcStamp) {
 const built=buildAuditZones(market);
 if(!built)return {processed:false,reason:"insufficient_zone_candles"};
 const {p,zones}=built,symbol=p.mt5,stateKey="audit:zone-state:"+p.mt5;
 let state={};
 try{state=JSON.parse(await env.ALI_MARKET_DATA.get(stateKey)||"{}")||{};}catch{}
 const ct=Number(utcStamp),c={...candle,time:ct};
 const prefix=symbol+"|";
 const emit=async(z,event,extra={})=>saveZoneEvent(env,symbol,{
  time:new Date(ct*1000).toISOString(),candle_time:ct,symbol,event,digits:p.digits,
  zone_id:z.id||"",tf:z.tf||"",side:z.side||"",lo:z.lo,hi:z.hi,zone_price:z.price,
  open:c.open,high:c.high,low:c.low,close:c.close,tick_volume:c.tick_volume||0,
  h1:built.structureH1,h4:built.structureH4,d1:built.structureD1,
  emaH1:built.trend1,emaH4:built.trend4,
  mfe_pips:Number.isFinite(Number(extra.mfe))?Number(extra.mfe)/p.pipSize:null,
  mae_pips:Number.isFinite(Number(extra.mae))?Number(extra.mae)/p.pipSize:null,...extra
 });
 const update=async(z)=>{
  const key=prefix+(z.id||[z.side,z.tf,Number(z.price).toFixed(6)].join("|"));
  let st=state[key]||{id:z.id,side:z.side,tf:z.tf,lo:z.lo,hi:z.hi,price:z.price,status:"WATCH",lastTime:0,testTime:0,bars:0,mfe:0,mae:0};
  if(ct<=Number(st.lastTime||0))return;
  st.lo=z.lo;st.hi=z.hi;st.price=z.price;st.lastTime=ct;
  const touched=c.low<=st.hi&&c.high>=st.lo;
  if(st.status==="WATCH"&&touched){
   st.status="TESTED";st.testTime=ct;st.bars=0;st.mfe=0;st.mae=0;
   await emit(z,z.side+" ZONE TEST",{zone_status:"TESTED"});
  }else if(st.status==="TESTED"||st.status==="RESPECTED"){
   st.bars++;
   const fav=z.side==="BUY"?Math.max(0,c.high-st.hi):Math.max(0,st.lo-c.low);
   const adv=z.side==="BUY"?Math.max(0,st.lo-c.low):Math.max(0,c.high-st.hi);
   st.mfe=Math.max(Number(st.mfe)||0,fav);st.mae=Math.max(Number(st.mae)||0,adv);
   const broke=z.side==="BUY"?c.close<st.lo:c.close>st.hi;
   const held=z.side==="BUY"?c.close>st.hi&&c.close>c.open:c.close<st.lo&&c.close<c.open;
   if(broke){
    await emit(z,st.status==="RESPECTED"?z.side+" BREAKOUT AFTER RESPECT":z.side+" NO RESPECT · BREAK",{zone_status:"BROKEN",bars_after_test:st.bars,mfe:st.mfe,mae:st.mae});
    st.status="BROKEN";st.endTime=ct;
   }else if(st.status==="TESTED"&&ct>Number(st.testTime)&&held){
    st.status="RESPECTED";
    await emit(z,z.side+" CONFIRMED RESPECT",{zone_status:"RESPECTED",bars_after_test:st.bars,mfe:st.mfe,mae:st.mae});
   }else if(st.bars>=12){
    await emit(z,z.side+" TEST WINDOW COMPLETE",{zone_status:st.status,bars_after_test:st.bars,mfe:st.mfe,mae:st.mae});
    st.status="COMPLETE";st.endTime=ct;
   }
  }
  state[key]=st;
 };
 for(const [key,st] of Object.entries(state)){
  if(!key.startsWith(prefix)||!st||!["WATCH","TESTED","RESPECTED"].includes(st.status)||ct<=Number(st.lastTime||0))continue;
  const z={id:st.id,side:st.side,tf:st.tf,lo:Number(st.lo),hi:Number(st.hi),price:Number(st.price)};
  if(Number.isFinite(z.lo)&&Number.isFinite(z.hi))await update(z);
 }
 for(const z of zones)await update(z);
 state[prefix+"lastM15"]=ct;
 const keys=Object.keys(state).filter(k=>k.startsWith(prefix)&&!k.endsWith("|lastM15"));
 if(keys.length>600){
  keys.sort((a,b)=>(Number(state[a]?.lastTime)||0)-(Number(state[b]?.lastTime)||0));
  for(const k of keys.slice(0,keys.length-600))delete state[k];
 }
 await env.ALI_MARKET_DATA.put(stateKey,JSON.stringify(state),{expirationTtl:ZONE_STATE_TTL});
 return {processed:true,symbol,candle_time:ct,candidate_zones:zones.length,tracked_zones:keys.length};
}

async function runAuditSweep(env) {
  if (!env.ALI_MARKET_DATA) throw new Error("kv_not_configured");

  let cursor;
  let scanned = 0;
  let recorded = 0;
  let zoneProcessed = 0;
  let zoneSkipped = 0;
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
        // Run zone audit even when the M15 candle was already stored by an earlier
        // Worker version. Zone state deduplicates repeated processing by candle time.
        if (result.candle_time && result.candle) {
          const zoneResult = await runZoneAudit(env, market, result.candle, result.candle_time);
          result.zone_audit = zoneResult;
          if (zoneResult.processed) zoneProcessed++;
          else zoneSkipped++;
        }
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
    new_m15_records: recorded,
    zone_audit_processed: zoneProcessed,
    zone_audit_skipped: zoneSkipped
  }), { expirationTtl: AUDIT_TTL });

  return { scanned_symbols: scanned, new_m15_records: recorded, zone_audit_processed: zoneProcessed, zone_audit_skipped: zoneSkipped, results };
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
        version: "1.5",
        mode: "MT5 push + scheduled server-side V4.1 zone audit + pip metrics",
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
        version: "1.5",
        symbol: symbol || "ALL",
        returned: Math.min(events.length, MAX_AUDIT_RETURN),
        total_in_page: events.length,
        retention_days: 30,
        last_cron_run: lastRunRaw ? JSON.parse(lastRunRaw) : null,
        last_cron_error: lastErrorRaw ? JSON.parse(lastErrorRaw) : null,
        events: events.slice(0, MAX_AUDIT_RETURN)
      });
    }

    if (url.pathname === "/zone-audit" && req.method === "GET") {
      if (!env.ALI_MARKET_DATA) return reply({ ok: false, error: "kv_not_configured" }, 503);
      const symbol = normalizeSymbol(url.searchParams.get("symbol") || "");
      const prefix = symbol ? "audit:zone-event:" + symbol + "|" : "audit:zone-event:";
      const pageSize = Math.min(1000, Math.max(100, Number(url.searchParams.get("page_size")) || 1000));
      const cursor = url.searchParams.get("cursor") || undefined;
      const page = await env.ALI_MARKET_DATA.list({ prefix, limit: pageSize, cursor });
      const events = [];
      for (const key of page.keys) {
        const value = await env.ALI_MARKET_DATA.get(key.name);
        if (value) { try { events.push(JSON.parse(value)); } catch {} }
      }
      events.sort((a,b)=>Number(b.candle_time)-Number(a.candle_time));
      const lastRunRaw = await env.ALI_MARKET_DATA.get("audit:worker:last_run");
      const lastErrorRaw = await env.ALI_MARKET_DATA.get("audit:worker:last_error");
      const limit = Math.min(100, Math.max(1, Number(url.searchParams.get("limit")) || 100));
      return reply({
        ok: true,
        version: "1.5",
        symbol: symbol || "ALL",
        returned: Math.min(events.length, limit),
        total_in_page: events.length,
        list_complete: page.list_complete,
        next_cursor: page.list_complete ? null : page.cursor,
        retention_days: 30,
        last_cron_run: lastRunRaw ? JSON.parse(lastRunRaw) : null,
        last_cron_error: lastErrorRaw ? JSON.parse(lastErrorRaw) : null,
        events: events.slice(0, limit)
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
          new_m15_records: result.new_m15_records,
          zone_audit_processed: result.zone_audit_processed,
          zone_audit_skipped: result.zone_audit_skipped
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
