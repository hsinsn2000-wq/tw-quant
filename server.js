// 台股量化查詢的後端:代理證交所(TWSE)與櫃買中心(TPEx)公開資料。
// 零依賴,需要 Node 18 以上。  用法:node build.js && node server.js
'use strict';
const http = require('http');
const fs = require('fs');
const path = require('path');

const PORT = process.env.PORT || 8787;
const UA = 'Mozilla/5.0 (compatible; tw-quant/1.0)';
const MIN_GAP_MS = 400; // 對交易所的請求間隔,避免被限流
const sleep = ms => new Promise(r => setTimeout(r, ms));

/* ---------- 請求:節流 + 快取 ---------- */
const cache = new Map();
let chain = Promise.resolve();
function throttled(fn) {
  const p = chain.then(fn);
  chain = p.catch(() => {}).then(() => sleep(MIN_GAP_MS));
  return p;
}
async function getJSON(url, ttl) {
  const hit = cache.get(url);
  if (hit && Date.now() - hit.t < ttl) return hit.v;
  // 最多試 2 次(逾時 20 秒);仍失敗時,若有舊快取就先給舊的,不要讓整個查詢掛掉
  let lastErr;
  for (let k = 0; k < 2; k++) {
    try {
      const v = await throttled(async () => {
        const r = await fetch(url, { headers: { 'user-agent': UA, accept: 'application/json' }, signal: AbortSignal.timeout(20000) });
        if (!r.ok) throw new Error('上游回應 HTTP ' + r.status);
        const txt = await r.text();
        if (/^\s*</.test(txt)) throw new Error('交易所回傳的是網頁而不是資料(可能在維護,或暫時限制連線)');
        return JSON.parse(txt);
      });
      cache.set(url, { t: Date.now(), v });
      return v;
    } catch (e) { lastErr = e; if (k === 0) await new Promise(r => setTimeout(r, 1500)); }
  }
  if (hit) return hit.v;
  throw lastErr;
}
const MIN = 60e3, HOUR = 60 * MIN, DAY = 24 * HOUR;

/* ---------- 解析 ---------- */
function num(s) {
  if (s == null) return null;
  const t = String(s).replace(/,/g, '').trim();
  if (!t || t === '--' || t === '---') return null;
  const v = parseFloat(t);
  return Number.isFinite(v) ? v : null;
}
function rocToISO(s) {
  const m = String(s).trim().match(/^(\d{2,3})[\/\-](\d{1,2})[\/\-](\d{1,2})$/);
  return m ? `${+m[1] + 1911}-${m[2].padStart(2, '0')}-${m[3].padStart(2, '0')}` : null;
}
function rocCompactToISO(s) {
  const m = String(s).trim().match(/^(\d{2,3})(\d{2})(\d{2})$/);
  return m ? `${+m[1] + 1911}-${m[2]}-${m[3]}` : null;
}
function fieldIndex(fields, re) { return fields.findIndex(f => re.test(String(f))); }

// TWSE 個股日成交資訊(STOCK_DAY),成交股數為「股」
function parseTwseDay(j) {
  if (!j || j.stat !== 'OK' || !Array.isArray(j.data) || !Array.isArray(j.fields)) return { name: null, bars: [] };
  const f = j.fields;
  const iD = fieldIndex(f, /日期/), iV = fieldIndex(f, /成交股數/), iO = fieldIndex(f, /開盤/), iH = fieldIndex(f, /最高/), iL = fieldIndex(f, /最低/), iC = fieldIndex(f, /收盤/);
  const tm = String(j.title || '').match(/\s(\d{4,6}[A-Z]?)\s+(\S+)\s+各日成交資訊/);
  const bars = [];
  for (const r of j.data) {
    const d = rocToISO(r[iD]), c = num(r[iC]);
    if (!d || c == null) continue;
    bars.push({ d, o: num(r[iO]) ?? c, h: num(r[iH]) ?? c, l: num(r[iL]) ?? c, c, v: num(r[iV]) || 0 });
  }
  return { name: tm ? tm[2] : null, bars };
}
// TPEx 個股日成交資訊,成交量單位為「仟股」。新舊兩種回傳格式都處理。
function parseTpexDay(j) {
  const rows = (j && j.tables && j.tables[0] && j.tables[0].data) || (j && j.aaData) || [];
  const bars = [];
  for (const r of rows) {
    const d = rocToISO(r[0]), c = num(r[6]);
    if (!d || c == null) continue;
    bars.push({ d, o: num(r[3]) ?? c, h: num(r[4]) ?? c, l: num(r[5]) ?? c, c, v: (num(r[1]) || 0) * 1000 });
  }
  return { name: null, bars };
}

/* ---------- 資料抓取 ---------- */
function monthsBack(count) {
  const out = [], now = new Date(Date.now() + 8 * HOUR); // 台北時間
  let y = now.getUTCFullYear(), m = now.getUTCMonth() + 1;
  for (let i = 0; i < count; i++) {
    out.push({ y, m });
    m--; if (m === 0) { m = 12; y--; }
  }
  return out.reverse();
}
const isCurrentMonth = ({ y, m }) => { const n = new Date(Date.now() + 8 * HOUR); return n.getUTCFullYear() === y && n.getUTCMonth() + 1 === m; };

async function twseMonth(code, { y, m }) {
  const url = `https://www.twse.com.tw/exchangeReport/STOCK_DAY?response=json&date=${y}${String(m).padStart(2, '0')}01&stockNo=${code}`;
  return parseTwseDay(await getJSON(url, isCurrentMonth({ y, m }) ? 10 * MIN : 30 * DAY));
}
async function tpexMonth(code, { y, m }) {
  const mm = String(m).padStart(2, '0');
  const ttl = isCurrentMonth({ y, m }) ? 10 * MIN : 30 * DAY;
  try {
    const r = parseTpexDay(await getJSON(`https://www.tpex.org.tw/www/zh-tw/afterTrading/tradingStock?code=${code}&date=${y}/${mm}/01&response=json`, ttl));
    if (r.bars.length) return r;
  } catch (e) { /* 改試舊版端點 */ }
  try {
    return parseTpexDay(await getJSON(`https://www.tpex.org.tw/web/stock/aftertrading/daily_trading_info/st43_result.php?l=zh-tw&d=${y - 1911}/${mm}&stkno=${code}`, ttl));
  } catch (e) { return { bars: [] }; } // 舊版端點已可能下架(回傳網頁),視為這個月沒資料,不要讓整個查詢失敗
}

const marketCache = new Map();
async function detectMarket(code) {
  const hit = marketCache.get(code);
  if (hit && Date.now() - hit.t < DAY) return hit.v;
  const recent = monthsBack(2).reverse();
  let v = null;
  for (const mo of recent) { if ((await twseMonth(code, mo)).bars.length) { v = 'TWSE'; break; } }
  if (!v) for (const mo of recent) { if ((await tpexMonth(code, mo)).bars.length) { v = 'TPEX'; break; } }
  if (v) marketCache.set(code, { t: Date.now(), v });
  return v;
}

async function fundamentals(code, market) {
  try {
    if (market === 'TWSE') {
      const all = await getJSON('https://openapi.twse.com.tw/v1/exchangeReport/BWIBBU_ALL', HOUR);
      const r = all.find(x => String(x.Code).trim() === code);
      if (!r) return { name: null, f: null };
      return { name: r.Name || null, f: { pe: num(r.PEratio), pb: num(r.PBratio), dy: num(r.DividendYield), date: rocCompactToISO(r.Date) } };
    }
    const all = await getJSON('https://www.tpex.org.tw/openapi/v1/tpex_mainboard_peratio_analysis', HOUR);
    const key = (o, re) => Object.keys(o).find(k => re.test(k));
    const r = all.find(x => String(x[key(x, /Code$/i)] || '').trim() === code);
    if (!r) return { name: null, f: null };
    return {
      name: r[key(r, /Name$/i)] || null,
      f: { pe: num(r[key(r, /PriceEarning|PEratio/i)]), pb: num(r[key(r, /PriceBook|PBratio/i)]), dy: num(r[key(r, /Yield/i)]), date: rocCompactToISO(r[key(r, /^Date$/i)]) }
    };
  } catch (e) { return { name: null, f: null }; }
}

// 三大法人買賣超日報(T86),單位為「股」
async function t86(dateISO) {
  const ymd = dateISO.replace(/-/g, '');
  const url = `https://www.twse.com.tw/rwd/zh/fund/T86?date=${ymd}&selectType=ALL&response=json`;
  const j = await getJSON(url, 12 * HOUR);
  if (!j || j.stat !== 'OK' || !Array.isArray(j.data)) {
    // 還沒公布(盤後 16:00 左右才有)或休市:只記 2 分鐘,公布後馬上能查到,不要把「沒資料」記 12 小時
    const e = cache.get(url); if (e) e.t = Date.now() - 12 * HOUR + 2 * MIN;
    return null;
  }
  const f = j.fields;
  const idx = {
    foreign: fieldIndex(f, /^外陸資買賣超股數\(不含外資自營商\)$|^外資買賣超股數$/),
    trust: fieldIndex(f, /^投信買賣超股數$/),
    dealer: fieldIndex(f, /^自營商買賣超股數$/),
    total: fieldIndex(f, /^三大法人買賣超股數$/)
  };
  if (idx.foreign < 0) idx.foreign = fieldIndex(f, /外.*買賣超股數/);
  return { idx, rows: j.data };
}
async function institutional(code, dates) {
  const out = [];
  for (const d of dates) {
    let day = null;
    try { day = await t86(d); } catch (e) { continue; }
    if (!day) continue;
    const r = day.rows.find(x => String(x[0]).trim() === code);
    if (!r) continue;
    const g = i => (i >= 0 ? num(r[i]) || 0 : 0);
    out.push({ d, foreign: g(day.idx.foreign), trust: g(day.idx.trust), dealer: g(day.idx.dealer), total: g(day.idx.total) });
  }
  return out;
}

/* ---------- 路由 ---------- */
const send = (res, status, obj) => { res.writeHead(status, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store' }); res.end(JSON.stringify(obj)); };
const validCode = c => /^[0-9]{4,6}[A-Z]?$/.test(c);

async function apiStock(code) {
  const market = await detectMarket(code);
  if (!market) return [404, { error: `找不到代號 ${code}。只支援上市與上櫃的股票/ETF;興櫃、剛掛牌或已下市的查不到,也請確認代號是否打對。` }];
  const bars = [];
  let name = null;
  for (const mo of monthsBack(14)) {
    const r = market === 'TWSE' ? await twseMonth(code, mo) : await tpexMonth(code, mo);
    if (r.name) name = r.name;
    bars.push(...r.bars);
  }
  if (!bars.length) return [502, { error: '交易所沒有回傳價格資料,請稍後再試。' }];
  const m = new Map(); bars.forEach(b => m.set(b.d, b));
  const sorted = Array.from(m.values()).sort((a, b) => (a.d < b.d ? -1 : 1));
  const fu = await fundamentals(code, market);
  return [200, { code, name: name || fu.name || code, market: market === 'TWSE' ? '上市' : '上櫃', bars: sorted, fundamental: fu.f }];
}
async function apiInst(code) {
  const market = await detectMarket(code);
  if (market !== 'TWSE') return [200, { rows: [] }];
  const [, stock] = await apiStock(code);
  const dates = (stock.bars || []).slice(-10).map(b => b.d);
  return [200, { rows: await institutional(code, dates) }];
}

/* ---------- 即時報價(證交所 MIS,非官方公開端點,盤中約每 5 秒更新) ---------- */
let misCookie = { v: '', t: 0 };
async function misSession() {
  if (misCookie.v && Date.now() - misCookie.t < 10 * MIN) return misCookie.v;
  const r = await fetch('https://mis.twse.com.tw/stock/index.jsp', { headers: { 'user-agent': UA }, signal: AbortSignal.timeout(10000) });
  const sc = typeof r.headers.getSetCookie === 'function' ? r.headers.getSetCookie() : [];
  const v = sc.map(s => s.split(';')[0]).join('; ');
  misCookie = { v, t: Date.now() };
  return v;
}
// 欄位:c 代號 n 名稱 z 最新成交價 y 昨收 o 開 h 高 l 低 v 累計成交量(張) t 時間 d 日期(YYYYMMDD) a/b 五檔賣價/買價(以 _ 分隔)
// 尚未成交時 z 為 "-",此時 price 為 null,前端不更新價格。
function parseMis(j) {
  const m = j && Array.isArray(j.msgArray) ? j.msgArray[0] : null;
  if (!m) return null;
  const first = s => { const x = String(s || '').split('_').map(num).find(v => v != null && v > 0); return x == null ? null : x; };
  const d = String(m.d || '');
  return {
    code: m.c, name: m.n || null,
    price: num(m.z), prev: num(m.y), open: num(m.o), high: num(m.h), low: num(m.l),
    pz: num(m.pz),
    // 回傳裡的 trade 物件是另一筆「最近成交」,附有自己的時間;可能比整份快照舊很多,使用前要比對時間
    tradeZ: m.trade ? num(m.trade.z) : null, tradeT: m.trade && m.trade.t ? m.trade.t : null,
    volLots: num(m.v), time: m.t || null,
    date: /^\d{8}$/.test(d) ? `${d.slice(0, 4)}-${d.slice(4, 6)}-${d.slice(6, 8)}` : null,
    bid: first(m.b), ask: first(m.a)
  };
}
// 證交所常把最新成交價 z 回成 "-"(實測 2330 盤中 z 與 pz 都是 "-")。處理順序:
// 1. z 有值 → 成交價
// 2. trade.z 有值,且 trade 時間距快照時間不超過 60 秒 → 成交價(太舊的不採用,實測曾差 17 分鐘)
// 3. pz 有值 → 參考價
// 4. 同一天、2 分鐘內自己記下的成交價 → 沿用
// 5. 最佳委買、委賣價的中間價 → 估價,前端會標示
const lastTrade = new Map();
const secOf = t => { const m = String(t || '').match(/^(\d{1,2}):(\d{2}):(\d{2})$/); return m ? +m[1] * 3600 + +m[2] * 60 + +m[3] : null; };
function fillPrice(q) {
  const remember = () => lastTrade.set(q.code, { price: q.price, date: q.date, at: Date.now() });
  if (q.price != null) { remember(); q.priceKind = 'trade'; return q; }
  const a = secOf(q.tradeT), b = secOf(q.time);
  if (q.tradeZ != null && a != null && b != null && b - a >= 0 && b - a <= 60) { q.price = q.tradeZ; remember(); q.priceKind = 'trade'; return q; }
  if (q.pz != null && q.pz > 0) { q.price = q.pz; q.priceKind = 'pz'; return q; }
  const lt = lastTrade.get(q.code);
  if (lt && lt.date === q.date && Date.now() - lt.at <= 120000) { q.price = lt.price; q.priceKind = 'last'; }
  else if (q.bid != null && q.ask != null) { q.price = (q.bid + q.ask) / 2; q.priceKind = 'mid'; }
  return q;
}
const quoteCache = new Map();
async function apiQuote(code, raw) {
  const hit = quoteCache.get(code);
  if (!raw && hit && Date.now() - hit.t < 4000) return [200, hit.v];
  const market = await detectMarket(code);
  if (!market) return [404, { error: `找不到代號 ${code}` }];
  const ex = `${market === 'TWSE' ? 'tse' : 'otc'}_${code}.tw`;
  const url = `https://mis.twse.com.tw/stock/api/getStockInfo.jsp?ex_ch=${ex}&json=1&delay=0&_=${Date.now()}`;
  let q = null;
  for (let attempt = 0; attempt < 2 && !q; attempt++) {
    const cookie = await misSession();
    const r = await fetch(url, { headers: { 'user-agent': UA, accept: 'application/json', referer: 'https://mis.twse.com.tw/stock/fibest.jsp', cookie }, signal: AbortSignal.timeout(10000) });
    if (!r.ok) throw new Error('即時報價上游回應 HTTP ' + r.status);
    const j = await r.json();
    if (raw) return [200, { raw: (j && j.msgArray && j.msgArray[0]) || null, rtcode: j && j.rtcode }]; // 除錯用:原封不動回傳證交所的欄位
    q = parseMis(j);
    if (!q) misCookie = { v: '', t: 0 }; // 可能是 session 過期,重新取得後再試一次
  }
  if (!q) return [502, { error: '即時報價暫時沒有資料' }];
  fillPrice(q);
  quoteCache.set(code, { t: Date.now(), v: q });
  return [200, q];
}

// 分鐘 K:資料來自 Yahoo 財經 chart 端點(證交所免費端點沒有分 K)。1 分 K 只保留近 7 天,其餘近 1 個月。
const TF = { 1: ['1m', '7d'], 5: ['5m', '1mo'], 15: ['15m', '1mo'], 30: ['30m', '1mo'] };
function parseYahooChart(j) {
  const r = j && j.chart && j.chart.result && j.chart.result[0];
  if (!r || !Array.isArray(r.timestamp) || !r.indicators || !r.indicators.quote || !r.indicators.quote[0]) return [];
  const q = r.indicators.quote[0], off = (r.meta && r.meta.gmtoffset) != null ? r.meta.gmtoffset : 28800, bars = [];
  r.timestamp.forEach((ts, i) => {
    const o = q.open[i], h = q.high[i], l = q.low[i], c = q.close[i];
    if (o == null || h == null || l == null || c == null) return;
    const iso = new Date((ts + off) * 1000).toISOString();
    bars.push({ d: iso.slice(0, 10) + ' ' + iso.slice(11, 16), o, h, l, c, v: q.volume[i] || 0 });
  });
  return bars;
}
async function apiIntraday(code, tf) {
  if (!TF[tf]) return [400, { error: '不支援的週期' }];
  const market = await detectMarket(code);
  if (!market) return [404, { error: `找不到代號 ${code}` }];
  const [iv, rg] = TF[tf];
  const url = `https://query1.finance.yahoo.com/v8/finance/chart/${code}${market === 'TWSE' ? '.TW' : '.TWO'}?interval=${iv}&range=${rg}`;
  const bars = parseYahooChart(await getJSON(url, 20000));
  if (!bars.length) return [502, { error: '分鐘資料暫時沒有內容' }];
  return [200, { code, tf, bars }];
}

// ETF 成分股:沒有交易所的統一公開接口,這裡讀財經網站(玩股網)「成分股」頁的 HTML 表格。
// 版面一改就可能失效,所以解析寫得寬鬆:逐列找「代號 + 名稱 + 百分比」。
const holdCache = new Map();
// 解析 HTML 表格列:一列需有「名稱」與「百分比」,代號有就取(沒有就之後用名稱對照)。
function parseHoldings(html) {
  const text = s => String(s).replace(/<script[\s\S]*?<\/script>/gi, '').replace(/<[^>]+>/g, ' ').replace(/&nbsp;/g, ' ').replace(/&amp;/g, '&').replace(/\s+/g, ' ').trim();
  const rows = [], seen = new Set();
  for (const m of String(html).matchAll(/<tr[\s\S]*?<\/tr>/gi)) {
    const cells = [...m[0].matchAll(/<t[dh][^>]*>([\s\S]*?)<\/t[dh]>/gi)].map(c => text(c[1])).filter(Boolean);
    const iCode = cells.findIndex(c => /^\d{4,6}[A-Z]?$/.test(c));
    const rest = iCode >= 0 ? cells.slice(iCode + 1) : cells;
    const pc = rest.filter(c => /^\d+(\.\d+)?\s*%$/.test(c) || /^\d{1,2}\.\d{1,4}$/.test(c));
    const name = rest.find(c => !/^[-+\d.,%\s]+$/.test(c) && c.length <= 20 && !/比|名稱|代號|股數|金額|合計|總計|小計|現金|其他|淨值/.test(c));
    if (!pc.length || !name) continue;
    const w = parseFloat(pc[0]);
    if (!(w > 0 && w <= 100)) continue;
    const key = iCode >= 0 ? cells[iCode] : name;
    if (seen.has(key)) continue;
    seen.add(key);
    rows.push(iCode >= 0 ? { code: cells[iCode], name, w } : { name, w });
  }
  return rows;
}
// 無代號的來源:用證交所上市公司名稱對照補代號(找不到就留空)
async function fillCodes(rows) {
  if (rows.every(r => r.code)) return rows;
  try {
    const all = await getJSON('https://openapi.twse.com.tw/v1/exchangeReport/BWIBBU_ALL', HOUR);
    const m = new Map(all.map(x => [String(x.Name || '').trim(), String(x.Code).trim()]));
    return rows.map(r => (r.code ? r : Object.assign({}, r, m.has(r.name) ? { code: m.get(r.name) } : {})));
  } catch (e) { return rows; }
}
const HOLD_SOURCES = [
  { name: '玩股網', url: c => `https://www.wantgoo.com/stock/etf/${c}/constituent` },
  { name: 'MoneyDJ', url: c => `https://www.moneydj.com/etf/x/basic/basic0007b.xdjhtm?etfid=${c}.tw` },
  { name: 'MoneyDJ 手機版', url: c => `https://m.moneydj.com/a4.aspx?a=AC${c.toUpperCase()}` },
  { name: 'Yahoo 股市', url: c => `https://tw.stock.yahoo.com/quote/${c.toUpperCase()}.TW/holding` }
];
const BROWSER_UA = 'Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 Mobile/15E148 Safari/604.1';
async function apiHoldings(code, debug) {
  if (!/^00\d{2,4}[A-Z]?$/.test(code)) return [200, { code, rows: [], note: '這不是 ETF' }];
  const hit = holdCache.get(code);
  if (!debug && hit && Date.now() - hit.t < 6 * HOUR) return [200, hit.v];
  const log = [];
  for (const src of HOLD_SOURCES) {
    try {
      const { status, html } = await throttled(async () => {
        const r = await fetch(src.url(code.toLowerCase()), { headers: { 'user-agent': BROWSER_UA, 'accept-language': 'zh-TW,zh;q=0.9', accept: 'text/html,application/xhtml+xml', referer: 'https://www.google.com/' }, signal: AbortSignal.timeout(15000) });
        return { status: r.status, html: r.ok ? await r.text() : '' };
      });
      let rows = status === 200 ? parseHoldings(html) : [];
      log.push({ source: src.name, status, bytes: html.length, rows: rows.length });
      if (rows.length >= 3) {
        rows = await fillCodes(rows);
        const dm = html.match(/(20\d{2})[\/-](\d{1,2})[\/-](\d{1,2})/);
        const v = { code, rows, date: dm ? `${dm[1]}-${dm[2].padStart(2, '0')}-${dm[3].padStart(2, '0')}` : null, source: src.name };
        holdCache.set(code, { t: Date.now(), v });
        return [200, debug ? Object.assign({ log }, v) : v];
      }
    } catch (e) { log.push({ source: src.name, error: String(e.message || e) }); }
  }
  const brief = log.map(l => `${l.source}:${l.error ? '連線失敗' : 'HTTP ' + l.status + (l.status === 200 ? '(讀不到表格)' : '')}`).join('、');
  return [502, { error: '所有成分股來源都讀不到(' + brief + ')', log }];
}

// ETF 即時預估淨值與折溢價:證交所 MIS 的 all_etf.txt(欄位 a 代號 b 名稱 e 成交價 f 預估淨值 g 預估折溢價% h 前一日淨值 i 日期 j 時間)。
// 不確定外層結構,所以遞迴找出「同時有 a 與 f」的物件。
function parseEtfNav(j, code) {
  let found = null;
  (function walk(x) {
    if (found || x == null || typeof x !== 'object') return;
    if (!Array.isArray(x) && String(x.a || '').trim().toUpperCase() === code && 'f' in x) { found = x; return; }
    for (const k of Object.keys(x)) walk(x[k]);
  })(j);
  if (!found) return null;
  const price = num(found.e), nav = num(found.f), prevNav = num(found.h);
  let prem = num(found.g);
  if (nav != null && nav > 0 && price != null && price > 0) prem = (price - nav) / nav * 100;
  const d = String(found.i || '');
  return { code, name: found.b || null, price, nav, prevNav, prem, date: /^\d{8}$/.test(d) ? `${d.slice(0, 4)}-${d.slice(4, 6)}-${d.slice(6, 8)}` : null, time: found.j || null, units: num(found.c), unitChange: num(found.d) };
}
const navCache = { t: 0, v: null };
async function apiEtfNav(code) {
  if (!/^00\d{2,4}[A-Z]?$/.test(code)) return [200, { code, nav: null, note: '這不是 ETF' }];
  if (!navCache.v || Date.now() - navCache.t > 15000) {
    const cookie = await misSession();
    const r = await fetch('https://mis.twse.com.tw/stock/data/all_etf.txt?' + Date.now(), { headers: { 'user-agent': UA, referer: 'https://mis.twse.com.tw/stock/fibest.jsp', cookie }, signal: AbortSignal.timeout(15000) });
    if (!r.ok) throw new Error('預估淨值來源回應 HTTP ' + r.status);
    navCache.v = JSON.parse(await r.text()); navCache.t = Date.now();
  }
  const v = parseEtfNav(navCache.v, code);
  if (!v) return [404, { error: '證交所預估淨值清單裡沒有這檔(可能不是 ETF,或尚未揭露)' }];
  return [200, v];
}

// 同時支援兩種擺法:完整專案(dist/standalone.html)與只有 3 個檔案的精簡部署包(根目錄的 standalone.html)
const DIST = [path.join(__dirname, 'standalone.html'), path.join(__dirname, 'dist', 'standalone.html')].find(p => fs.existsSync(p)) || path.join(__dirname, 'dist', 'standalone.html');
const server = http.createServer(async (req, res) => {
  const u = new URL(req.url, 'http://x');
  try {
    if (u.pathname === '/' || u.pathname === '/index.html') {
      res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-cache' });
      return res.end(fs.readFileSync(DIST));
    }
    if (u.pathname === '/healthz') return send(res, 200, { ok: true });
    if (['/api/stock', '/api/inst', '/api/quote', '/api/intraday', '/api/holdings', '/api/etfnav'].includes(u.pathname)) {
      const code = String(u.searchParams.get('code') || '').toUpperCase();
      if (!validCode(code)) return send(res, 400, { error: '股票代號格式不正確' });
      const [status, body] = u.pathname === '/api/stock' ? await apiStock(code) : u.pathname === '/api/inst' ? await apiInst(code) : u.pathname === '/api/intraday' ? await apiIntraday(code, +u.searchParams.get('tf')) : u.pathname === '/api/holdings' ? await apiHoldings(code, u.searchParams.get('debug') === '1') : u.pathname === '/api/etfnav' ? await apiEtfNav(code) : await apiQuote(code, u.searchParams.get('raw') === '1');
      return send(res, status, body);
    }
    send(res, 404, { error: 'not found' });
  } catch (e) {
    const msg = /timeout|aborted/i.test(String(e.message)) ? '證交所回應逾時(它有時會變慢,或暫時限制連線),請等 1 到 2 分鐘再按一次查詢' : e.message;
    send(res, 502, { error: '讀取交易所資料失敗:' + msg });
  }
});

if (require.main === module) {
  if (!fs.existsSync(DIST)) { console.error('找不到 dist/standalone.html,請先執行 node build.js'); process.exit(1); }
  server.listen(PORT, () => console.log(`台股量化查詢 http://localhost:${PORT}/#2330`));
}
module.exports = { parseEtfNav, parseHoldings, parseYahooChart, parseMis, fillPrice, parseTwseDay, parseTpexDay, rocToISO, rocCompactToISO, num, monthsBack };
