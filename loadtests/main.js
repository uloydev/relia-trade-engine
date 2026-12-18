import http from "k6/http";
import crypto from "k6/crypto";
import exec from "k6/execution";
import { SharedArray } from "k6/data";
import { check } from "k6";
import { Counter, Gauge, Trend } from "k6/metrics";

const PROFILE = __ENV.LOADTEST_PROFILE ?? "smoke";
const STATUS_ONLY = PROFILE === "qualification-status-only";
if (!STATUS_ONLY && !["smoke", "dedicated", "step", "production-client"].includes(PROFILE)) throw new Error("unknown LOADTEST_PROFILE");
const DEDICATED = PROFILE === "dedicated";
const STRICT = DEDICATED || PROFILE === "step";
const CLIENT = PROFILE === "production-client" || STATUS_ONLY;
const MODE = __ENV.LOADTEST_MODE || "load";
const WORKLOAD = __ENV.LOADTEST_WORKLOAD || "mixed";
const BASE_URL = __ENV.BASE_URL || "http://127.0.0.1:18080";
const EMAIL = __ENV.LOADGEN_EMAIL || "trader@relia.local";
const PASSWORD = __ENV.LOADGEN_PASSWORD || "relia-loadtest-pass";
const ORDER_SHARE = Number(__ENV.LOADTEST_ORDER_SHARE || 60);
const RATE = Number(__ENV.LOADTEST_RATE || 200);
const DURATION = __ENV.LOADTEST_DURATION || (DEDICATED ? "5m" : "10s");
const durationParts = /^(\d+)([sm])$/.exec(DURATION);
const durationSeconds = durationParts && Number(durationParts[1]) * (durationParts[2] === "m" ? 60 : 1);
const expectedRequests = MODE === "load" && durationSeconds ? RATE * durationSeconds : null;
if (DEDICATED && (MODE !== "load" || WORKLOAD !== "mixed" || ORDER_SHARE !== 60 || RATE !== 200 ||
    !Number.isSafeInteger(expectedRequests) || durationSeconds < 300)) {
  throw new Error("dedicated requires load mode, mixed workload, 60% order share, 200 req/s and >=5m (whole s/m)");
}
if (PROFILE === "step" && (MODE !== "load" || WORKLOAD !== "mixed" || ORDER_SHARE !== 60 ||
    !Number.isSafeInteger(RATE) || RATE < 200 || !Number.isSafeInteger(expectedRequests) || durationSeconds < 300)) {
  throw new Error("step requires mixed constant arrival, 60% selector, >=200 req/s for >=5m");
}
// One blocking call per VU: in stock k6 the fixed VU pool *is* the inflight ceiling.
// CPU quota, cpuset and GOMAXPROCS are separate, fixed controls on the k6 process.
const INFLIGHT = Number(__ENV.LOADTEST_INFLIGHT ?? 384);
const PRE_VUS = Number(__ENV.LOADTEST_PRE_VUS || (CLIENT ? INFLIGHT : 200));
const MAX_VUS = Number(__ENV.LOADTEST_MAX_VUS || (CLIENT ? INFLIGHT : 400));
const ACCOUNT_COUNT = Number(__ENV.LOADTEST_ACCOUNTS ?? 1);
const RUN_ID = __ENV.LOADTEST_RUN_ID;
if (STATUS_ONLY && (WORKLOAD !== "orders" || !RUN_ID || !/^http:\/\/127\.0\.0\.1:\d{1,5}$/.test(BASE_URL))) {
  throw new Error("qualification-status-only requires orders, a responder run ID and an explicit loopback port");
}
if (CLIENT && (MODE !== "load" || !["mixed", "orders"].includes(WORKLOAD) || ORDER_SHARE !== 60 ||
    !Number.isSafeInteger(RATE) || RATE <= 0 || !Number.isSafeInteger(expectedRequests) || expectedRequests <= 0 ||
    ![256, 384, 512].includes(INFLIGHT) || PRE_VUS !== INFLIGHT || MAX_VUS !== INFLIGHT ||
    !Number.isSafeInteger(ACCOUNT_COUNT) || ACCOUNT_COUNT < 1 || ACCOUNT_COUNT > expectedRequests ||
    (RUN_ID !== undefined && !/^[a-zA-Z0-9_-]{1,64}$/.test(RUN_ID)))) {
  throw new Error("production-client requires mixed|orders, load, 60% selector, positive integer rate and whole s/m, " +
    "fixed pre=max=LOADTEST_INFLIGHT (256, 384 or 512), valid account count and optional unique public run ID");
}
// Mount test-only JSON read-only in Docker. Never put passwords/bearers in labels or summary data.
const credentials = CLIENT ? new SharedArray("loadtest credentials", () => {
  let rows = [{ email: EMAIL, password: PASSWORD }];
  if (__ENV.LOADTEST_CREDENTIALS_FILE !== undefined) {
    try { rows = JSON.parse(open(__ENV.LOADTEST_CREDENTIALS_FILE)); }
    catch (_) { throw new Error("cannot read test credential file as JSON"); }
  }
  if (!Array.isArray(rows) || rows.length < ACCOUNT_COUNT) {
    throw new Error("insufficient test credentials for requested distinct accounts; MVP seed supplies one");
  }
  rows = rows.slice(0, ACCOUNT_COUNT);
  if (rows.some((c) => !c || typeof c.email !== "string" || !c.email.trim() || typeof c.password !== "string" || !c.password) ||
      new Set(rows.map((c) => c.email.trim())).size !== rows.length) {
    throw new Error("requested accounts require distinct valid test credentials");
  }
  return rows.map(({ email, password }) => ({ email, password }));
}) : null;

const VUS = Number(__ENV.LOADTEST_VUS || 16);
const STRESS_RATES = (__ENV.LOADTEST_STRESS_RATES || "10,100,300,800")
  .split(",")
  .map((value) => Number(value.trim()))
  .filter((value) => Number.isFinite(value) && value > 0);
const STRESS_STAGE_SECONDS = Number(__ENV.LOADTEST_STRESS_STAGE_SECONDS || 5);
const STRESS_STAGES = STRESS_RATES.map((rate) => ({
  target: rate,
  duration: `${STRESS_STAGE_SECONDS}s`,
}));

const summaryTrendStats = [
  "avg",
  "min",
  "med",
  "max",
  "p(50)",
  "p(90)",
  "p(95)",
  "p(99)",
  "p(99.9)",
  "count",
];

const scenario =
  MODE === "vus"
    ? {
        vus: {
          executor: "constant-vus",
          vus: VUS,
          duration: DURATION,
          gracefulStop: "5s",
        },
      }
    : MODE === "stress"
      ? {
          stress: {
            executor: "ramping-arrival-rate",
            startRate: STRESS_RATES.length > 0 ? Math.min(STRESS_RATES[0], 10) : 10,
            timeUnit: "1s",
            preAllocatedVUs: PRE_VUS,
            maxVUs: MAX_VUS,
            stages: STRESS_STAGES,
          },
        }
      : {
          load: {
            executor: "constant-arrival-rate",
            rate: RATE,
            timeUnit: "1s",
            duration: DURATION,
            preAllocatedVUs: PRE_VUS,
            maxVUs: MAX_VUS,
          },
        };

export const options = {
  scenarios: scenario,
  summaryTrendStats,
  maxRedirects: 0,
  ...(STATUS_ONLY ? { discardResponseBodies: true } : {}),
  ...(CLIENT ? { noConnectionReuse: false, noVUConnectionReuse: false } : {}),
  thresholds: CLIENT ? {
    issued_requests: [`count>=${expectedRequests}`], measured_responses: [`count>=${expectedRequests}`],
    iterations: [`count>=${expectedRequests}`],
    ...(STATUS_ONLY ? {} : { fresh_order_samples: [WORKLOAD === "orders" ? `count>=${expectedRequests}` : "count>0"] }),
    dropped_iterations: ["count==0"], unfinished_requests: ["count==0"], load_errors: ["count==0"], checks: ["rate==1"],
    ...(WORKLOAD === "mixed" ? Object.fromEntries(["order_retry_requests", "order_modify_requests", "order_cancel_requests",
      "quotes_requests", "account_requests", "positions_requests"].map((name) => [name, ["count>0"]])) : {}),
    ...(ACCOUNT_COUNT > 1 ? Object.fromEntries(Array.from({ length: ACCOUNT_COUNT },
      (_, i) => [`issued_requests{credential_slot:${i}}`, ["count>0"]])) : {}),
  } : STRICT
    ? {
        ...(DEDICATED ? { fresh_order_ack_latency: ["p(50)<=1.2", "p(99)<=5"] } : {}),
        fresh_order_samples: ["count>=20000"],
        measured_responses: [`count>=${expectedRequests}`],
        iterations: [`count>=${expectedRequests}`],
        unfinished_requests: ["count==0"],
        dropped_iterations: ["count==0"],
        load_errors: ["count==0"],
        checks: ["rate==1"],
        order_retry_requests: ["count>0"],
        order_modify_requests: ["count>0"],
        order_cancel_requests: ["count>0"],
        quotes_requests: ["count>0"],
        account_requests: ["count>0"],
        positions_requests: ["count>0"],
      }
    : MODE === "load"
      ? {
          checks: ["rate>0.99"],
          "order_ack_latency": ["p(99)<5000"],
          dropped_iterations: ["count<1"],
        }
      : {},
};

const orderAck = new Trend("order_ack_latency", true);
const freshOrderAck = new Trend("fresh_order_ack_latency", true);
const freshOrderSamples = new Counter("fresh_order_samples");
const orderRetryRequests = new Counter("order_retry_requests");
const retryOrderAck = new Trend("retry_order_ack_latency", true);
const measuredResponses = new Counter("measured_responses");
const unfinishedRequests = new Counter("unfinished_requests");
const orderModifyLatency = new Trend("order_modify_latency", true);
const orderCancelLatency = new Trend("order_cancel_latency", true);
const quotesLatency = new Trend("quotes_latency", true);
const accountLatency = new Trend("account_latency", true);
const positionsLatency = new Trend("positions_latency", true);
const orderRequests = new Counter("order_requests");
const orderPlaceRequests = new Counter("order_place_requests");
const orderModifyRequests = new Counter("order_modify_requests");
const orderCancelRequests = new Counter("order_cancel_requests");
const idempotentReplays = new Counter("idempotent_replays");
const quotesRequests = new Counter("quotes_requests");
const accountRequests = new Counter("account_requests");
const positionsRequests = new Counter("positions_requests");
const loadErrors = new Counter("load_errors");

// Only workload calls use this transport. Login, setup reads, and separate warmup jobs never contribute.
const issued = CLIENT && new Counter("issued_requests");
const connectingPositive = CLIENT && new Counter("positive_connecting_requests");
const connectingZero = CLIENT && new Counter("zero_connecting_requests");
const lateConnecting = CLIENT && __ENV.LOADTEST_QUALIFICATION_CONNECTING === "1" && new Counter("positive_connecting_issued_at_or_after_200ms");
const transportErrors = CLIENT && new Counter("transport_error_returns");
const lastReturnMs = CLIENT && new Gauge("measured_return_since_start_ms");
const windowStart = CLIENT && __ENV.LOADTEST_QUALIFICATION_WINDOWS === "1" && new Gauge("qualification_scenario_start_ms");
let recordedWindowStart = false;
const measuredTiming = CLIENT && Object.fromEntries(["duration", "blocked", "connecting", "tls_handshaking"].map(
  (name) => [name, new Trend(`measured_${name}`, true)]));
const workloadHttp = CLIENT ? Object.fromEntries(["get", "post", "request"].map((method) => [method, (...args) => {
  if (windowStart && !recordedWindowStart) {
    windowStart.add(exec.scenario.startTime);
    recordedWindowStart = true;
  }
  issued.add(1, ACCOUNT_COUNT > 1 ? { credential_slot: String(vuState.slot) } : {});
  unfinishedRequests.add(1);
  const lateIssue = lateConnecting && Date.now() - exec.scenario.startTime >= 200;
  const res = http[method](...args);
  measuredResponses.add(1);
  unfinishedRequests.add(-1);
  if (res.status === 0) transportErrors.add(1);
  lastReturnMs.add(Date.now() - exec.scenario.startTime);
  for (const name in measuredTiming) measuredTiming[name].add(res.timings[name]);
  if (res.timings.connecting > 0) {
    connectingPositive.add(1);
    if (lateIssue) lateConnecting.add(1);
  }
  else if (res.timings.connecting === 0) connectingZero.add(1);
  return res;
}])) : http;

const ERROR_CODES = [
  "INVALID_ARGUMENT",
  "NO_MONEY",
  "MARKET_CLOSED",
  "SYMBOL_STALE",
  "RATE_LIMITED",
  "INTERNAL",
  "AUTH_REQUIRED",
  "AUTH_INVALID",
  "ORDER_NOT_FOUND",
  "ORDER_NOT_CANCELLABLE",
  "TENANT_MISMATCH",
  "DUPLICATE_ORDER_ID",
  "IDEMPOTENCY_CONFLICT",
  "HTTP_4XX",
  "HTTP_5XX",
  "OTHER",
];
const errorCounters = {};
for (const code of ERROR_CODES) {
  errorCounters[code] = new Counter(`error_${code.toLowerCase()}`);
}

// Per-VU state: each VU has its own init context copy.
const vuState = {
  pendingLimit: null,
  pendingReplay: null,
};

function parseMinor(value, scale) {
  const text = String(value).trim();
  const negative = text.startsWith("-");
  const unsigned = negative ? text.slice(1) : text;
  const parts = unsigned.split(".");
  const whole = Number(parts[0] || "0");
  const fraction = `${parts[1] || ""}${"0".repeat(scale)}`.slice(0, scale);
  const minor = whole * 10 ** scale + Number(fraction || "0");
  return negative ? -minor : minor;
}

function formatMinor(minor, scale) {
  const negative = minor < 0;
  const absolute = Math.abs(minor);
  const power = 10 ** scale;
  const whole = Math.floor(absolute / power);
  const fraction = String(absolute % power).padStart(scale, "0");
  return `${negative ? "-" : ""}${whole}.${fraction}`;
}

function offsetPrice(price, scale, tick, ticks) {
  const minor = parseMinor(price, scale) + parseMinor(tick, scale) * ticks;
  return formatMinor(Math.max(1, minor), scale);
}

function weightedOrderTypes() {
  const total = Math.max(1, Math.min(90, ORDER_SHARE));
  const market = Math.round(total * 0.6);
  const protectedMarket = Math.round(total * 0.15);
  const limitCycle = Math.round(total * 0.17);
  const retry = Math.max(0, total - market - protectedMarket - limitCycle);
  const remaining = 100 - total;
  const quotes = Math.round(remaining * 0.5);
  const account = Math.round(remaining * 0.25);
  return { market, protectedMarket, limitCycle, retry, quotes, account };
}

const WEIGHTS = weightedOrderTypes();

function positiveDecimal(value) {
  return typeof value === "string" && /^\d+(\.\d+)?$/.test(value) && Number(value) > 0 && Number.isFinite(Number(value));
}

function loginAccount(email, password) {
  const login = http.post(
    `${BASE_URL}/v1/auth/login`,
    JSON.stringify({ email, password }),
    { headers: { "Content-Type": "application/json" }, tags: { op: "setup" }, responseType: "text" },
  );
  if (login.status !== 200) {
    throw new Error(`login failed: status=${login.status}`);
  }
  const loginBody = CLIENT ? bodyOf(login) : login.json();
  if (!loginBody || typeof loginBody.token !== "string" || !loginBody.token.trim() ||
      !Number.isSafeInteger(loginBody.account_id) || loginBody.account_id <= 0) {
    throw new Error("login response missing token or account ID");
  }
  return { token: loginBody.token, accountId: loginBody.account_id };
}

export function setup() {
  if (STATUS_ONLY) {
    const stats = bodyOf(http.get(`${BASE_URL}/_control/stats`, { tags: { op: "setup" }, responseType: "text" }));
    if (!stats || stats.run_id !== RUN_ID || stats.observed_requests !== 0) {
      throw new Error("qualification-status-only requires a fresh matching synthetic responder");
    }
  }
  const accounts = CLIENT ? credentials.map(({ email, password }) => loginAccount(email, password)) : [loginAccount(EMAIL, PASSWORD)];
  if (CLIENT && (new Set(accounts.map((a) => a.accountId)).size !== ACCOUNT_COUNT ||
      new Set(accounts.map((a) => a.token)).size !== ACCOUNT_COUNT)) {
    throw new Error("login did not return distinct authenticated test accounts");
  }
  const headers = { Authorization: `Bearer ${accounts[0].token}` };
  const symbolsRes = http.get(`${BASE_URL}/v1/symbols`, {
    headers,
    tags: { op: "setup" },
    responseType: "text",
  });
  let symbols = [];
  if (symbolsRes.status === 200) {
    try {
      symbols = symbolsRes.json().map((spec) => ({
        symbol: spec.symbol,
        symbol_id: spec.symbol_id,
        price_scale: spec.price_scale,
        tick_size: spec.tick_size,
        min_qty: spec.min_qty,
        bid: null,
        ask: null,
      }));
    } catch (_) {
      symbols = [];
    }
  }
  if ((STRICT || CLIENT) && (!symbols.length || symbols.some((spec) =>
    typeof spec.symbol !== "string" || !spec.symbol.trim() || !Number.isSafeInteger(spec.symbol_id) || spec.symbol_id <= 0 ||
    !Number.isInteger(spec.price_scale) || spec.price_scale < 0 || spec.price_scale > 18 ||
    !positiveDecimal(spec.tick_size) || !positiveDecimal(spec.min_qty)) ||
    new Set(symbols.map((spec) => spec.symbol)).size !== symbols.length ||
    (CLIENT && new Set(symbols.map((spec) => spec.symbol_id)).size !== symbols.length))) {
    throw new Error(`invalid setup symbols: status=${symbolsRes.status}`);
  }
  if (symbols.length === 0) {
    symbols = [
      {
        symbol: "EURUSD",
        symbol_id: 1001,
        price_scale: 5,
        tick_size: "0.00001",
        min_qty: "0.01",
        bid: "1.08421",
        ask: "1.08433",
      },
    ];
  }
  const names = symbols.map((symbol) => symbol.symbol).join(",");
  const quotesRes = http.get(
    `${BASE_URL}/v1/quotes?symbols=${encodeURIComponent(names)}`,
    { headers, tags: { op: "setup" }, responseType: "text" },
  );
  if (quotesRes.status === 200) {
    try {
      const quotes = quotesRes.json();
      const byId = new Map();
      for (const quote of quotes) {
        if (quote && quote.symbol) byId.set(quote.symbol, quote);
      }
      for (const symbol of symbols) {
        const quote = byId.get(symbol.symbol);
        if (quote && positiveDecimal(quote.bid) && positiveDecimal(quote.ask) &&
            (!(STRICT || CLIENT) || (quote.symbol_id === symbol.symbol_id && quote.stale === false && Number(quote.ask) >= Number(quote.bid)))) {
          symbol.bid = quote.bid;
          symbol.ask = quote.ask;
        }
      }
    } catch (_) {
      // Leave fallback prices null; protected/limit ops will use market fallback.
    }
  }
  if ((STRICT || CLIENT) && symbols.some((spec) => !spec.bid || !spec.ask)) {
    throw new Error(`missing or invalid setup quotes: status=${quotesRes.status}`);
  }
  return {
    ...accounts[0],
    ...(CLIENT ? { accounts } : {}),
    symbols,
    runId: (CLIENT && RUN_ID) || `${Date.now()}-${Math.floor(Math.random() * 1_000_000)}`,
  };
}

function recordError(res) {
  loadErrors.add(1);
  let code = "OTHER";
  if (res.status >= 500) code = "HTTP_5XX";
  else if (res.status >= 400) code = "HTTP_4XX";
  try {
    const body = res.json();
    if (body && typeof body.code === "string") code = body.code;
  } catch (_) {
    // Non-JSON response; keep status-derived code.
  }
  if (!ERROR_CODES.includes(code)) code = "OTHER";
  errorCounters[code].add(1);
  return code;
}

function checkResponse(res, label, valid = true) {
  if (!CLIENT) measuredResponses.add(1);
  const ok = check(res, { [`${label} succeeded`]: (response) => response.status === 200 && valid });
  if (!ok) recordError(res);
  return ok;
}

function bodyOf(res) {
  if (res.status !== 200) return null;
  try { return res.json(); } catch (_) { return null; }
}

function validAccount(account, id) {
  const decimal = (v) => typeof v === "string" && /^-?\d+(\.\d+)?$/.test(v);
  return account && account.account_id === id && account.currency === "USD" && account.status === "active" &&
    [account.balance, account.equity, account.free_margin].every(decimal);
}

function checkedClientOrder(res, label, data, payload, key, original) {
  const body = bodyOf(res);
  const o = body && body.order;
  const market = payload.order_type === "market";
  // The gateway derives client_order_id from the placement key, including for PATCH/DELETE results.
  const valid = body && body.account && body.account.account_id === data.accountId && o &&
    Number.isSafeInteger(o.order_id) && o.order_id > 0 &&
    o.client_order_id === `web-${crypto.sha256(key, "hex").slice(0, 12)}` &&
    o.symbol === payload.symbol && data.symbols.some((s) => s.symbol === o.symbol && s.symbol_id === o.symbol_id) &&
    o.side === payload.side && o.qty === payload.qty && o.order_type === payload.order_type && o.reject_code === null &&
    o.sl === (payload.sl ?? null) && o.tp === (payload.tp ?? null) &&
    (market ? o.state === "filled" && positiveDecimal(o.fill_price) && Number.isSafeInteger(o.deal_id) && o.deal_id > 0 :
      o.state === (label === "cancel" ? "cancelled" : "pending") && o.limit_price === payload.limit_price &&
      o.deal_id === null && o.fill_price === null) &&
    (!original || (o.order_id === original.order_id && o.deal_id === original.deal_id && o.fill_price === original.fill_price));
  return checkResponse(res, label, Boolean(valid)) ? o : null;
}

function checkedOrderId(res, label) {
  let order;
  if (res.status === 200) {
    try {
      order = res.json().order;
    } catch (_) {
      // Count a malformed 200 as an error, never a fresh acknowledgement.
    }
  }
  const valid = order && Number.isSafeInteger(order.order_id) && order.order_id > 0 &&
    (label === "cancel" ? order.state === "cancelled" :
      ["accepted", "active", "pending", "filled", "partially_filled"].includes(order.state)) &&
    !order.reject_code;
  return checkResponse(res, label, Boolean(valid)) ? order.order_id : null;
}

function chooseOperation() {
  if (WORKLOAD === "orders") return "market";
  const selector = (__ITER * 37 + (__VU + 1) * 17) % 100;
  let cursor = 0;
  const slots = [
    ["market", WEIGHTS.market],
    ["protected", WEIGHTS.protectedMarket],
    ["limit_cycle", WEIGHTS.limitCycle],
    ["retry", WEIGHTS.retry],
    ["quotes", WEIGHTS.quotes],
    ["account", WEIGHTS.account],
    [
      "positions",
      100 -
        WEIGHTS.market -
        WEIGHTS.protectedMarket -
        WEIGHTS.limitCycle -
        WEIGHTS.retry -
        WEIGHTS.quotes -
        WEIGHTS.account,
    ],
  ];
  for (const [name, weight] of slots) {
    if (selector < cursor + weight) return name;
    cursor += weight;
  }
  return "positions";
}

function symbolFor(data) {
  const pair = Math.floor(__ITER / 2);
  return data.symbols[(pair + __VU) % data.symbols.length];
}

function sideFor() {
  return __ITER % 2 === 0 ? "buy" : "sell";
}

function placedOrder(res, reusedKey, data, payload, key, original) {
  if (CLIENT) return checkedClientOrder(res, "order", data, payload, key, original);
  const orderId = checkedOrderId(res, "order");
  return orderId && { order_id: orderId };
}

function postOrder(data, headers, payload, idempotencyKey, reusedKey = false, original = null) {
  if (CLIENT && reusedKey) orderRetryRequests.add(1);
  const res = workloadHttp.post(`${BASE_URL}/v1/orders`, JSON.stringify(payload), {
    headers: {
      ...headers,
      "Content-Type": "application/json",
      "Idempotency-Key": idempotencyKey,
    },
    tags: { op: "order" },
  });
  orderRequests.add(1);
  orderPlaceRequests.add(1);
  orderAck.add(res.timings.duration);
  if (STATUS_ONLY) {
    checkResponse(res, "order HTTP status");
    return null;
  }
  const order = placedOrder(res, reusedKey, data, payload, idempotencyKey, original);
  if (reusedKey) {
    if (!CLIENT) orderRetryRequests.add(1);
    retryOrderAck.add(res.timings.duration);
    if (order) idempotentReplays.add(1);
  } else if (order) {
    freshOrderSamples.add(1);
    freshOrderAck.add(res.timings.duration);
  }
  return order;
}

function advancePendingLimit(data, headers) {
  const pending = vuState.pendingLimit;
  if (!pending) return false;
  if (pending.stage === 1) {
    const nextLimit =
      pending.side === "buy"
        ? offsetPrice(pending.limitPrice, pending.scale, pending.tick, -5)
        : offsetPrice(pending.limitPrice, pending.scale, pending.tick, 5);
    const modify = workloadHttp.request(
      "PATCH",
      `${BASE_URL}/v1/orders/${pending.orderId}`,
      JSON.stringify({ limit_price: nextLimit }),
      {
        headers: {
          ...headers,
          "Content-Type": "application/json",
          "Idempotency-Key": `k6-${data.runId}-${__VU}-${pending.orderId}-modify`,
        },
        tags: { op: "order" },
      },
    );
    orderRequests.add(1);
    orderModifyRequests.add(1);
    orderModifyLatency.add(modify.timings.duration);
    if (CLIENT ? checkedClientOrder(modify, "modify", data, { ...pending.payload, limit_price: nextLimit }, pending.key, pending.original) :
        checkedOrderId(modify, "modify")) {
      pending.stage = 2;
      pending.limitPrice = nextLimit;
    } else {
      vuState.pendingLimit = null;
    }
  } else {
    const cancel = workloadHttp.request("DELETE", `${BASE_URL}/v1/orders/${pending.orderId}`, null, {
      headers: {
        ...headers,
        "Idempotency-Key": `k6-${data.runId}-${__VU}-${pending.orderId}-cancel`,
      },
      tags: { op: "order" },
    });
    orderRequests.add(1);
    orderCancelRequests.add(1);
    orderCancelLatency.add(cancel.timings.duration);
    if (CLIENT) checkedClientOrder(cancel, "cancel", data, { ...pending.payload, limit_price: pending.limitPrice }, pending.key, pending.original);
    else checkedOrderId(cancel, "cancel");
    vuState.pendingLimit = null;
  }
  return true;
}

function runIteration(data) {
  if (CLIENT) {
    // A replay/modify/cancel stays with its authenticated owner even when other VUs interleave.
    if (!vuState.pendingReplay && !vuState.pendingLimit) vuState.slot = exec.scenario.iterationInTest % ACCOUNT_COUNT;
    data = { ...data, ...data.accounts[vuState.slot] };
  }
  const headers = { Authorization: `Bearer ${data.token}` };
  if (CLIENT && RUN_ID) headers["X-Relia-Run"] = RUN_ID;

  // One HTTP request per iteration so arrival-rate values are exact HTTP requests/s.
  if (vuState.pendingReplay) {
    const replay = vuState.pendingReplay;
    vuState.pendingReplay = null;
    postOrder(data, headers, replay.payload, replay.key, true, replay.original);
    return;
  }
  if (advancePendingLimit(data, headers)) return;

  let op = chooseOperation();
  const symbol = symbolFor(data);
  // Smoke can run without setup quotes; still send one request. Dedicated setup rejects this.
  if ((op === "protected" || op === "limit_cycle") && (!symbol.bid || !symbol.ask)) op = "market";

  if (op === "retry") {
    const side = sideFor();
    const payload = {
      symbol: symbol.symbol,
      side,
      qty: symbol.min_qty,
      order_type: "market",
    };
    const key = `k6-${data.runId}-${__VU}-${__ITER}`;
    const order = postOrder(data, headers, payload, key);
    if (order) vuState.pendingReplay = { payload, key, original: order };
    return;
  }

  if (op === "limit_cycle") {
    const side = sideFor();
    const limitPrice =
      side === "buy"
        ? offsetPrice(symbol.bid, symbol.price_scale, symbol.tick_size, -500)
        : offsetPrice(symbol.ask, symbol.price_scale, symbol.tick_size, 500);
    const payload = {
      symbol: symbol.symbol,
      side,
      qty: symbol.min_qty,
      order_type: "limit",
      limit_price: limitPrice,
      time_in_force: "gtc",
    };
    const key = `k6-${data.runId}-${__VU}-${__ITER}-place`;
    const order = postOrder(data, headers, payload, key);
    if (order) {
      vuState.pendingLimit = {
        orderId: order.order_id, side, limitPrice, scale: symbol.price_scale, tick: symbol.tick_size, stage: 1,
        ...(CLIENT ? { original: order, payload, key } : {}),
      };
    }
    return;
  }

  if (op === "market" || op === "protected") {
    const side = sideFor();
    const payload = {
      symbol: symbol.symbol,
      side,
      qty: symbol.min_qty,
      order_type: "market",
    };
    if (op === "protected") {
      const sl =
        side === "buy"
          ? offsetPrice(symbol.bid, symbol.price_scale, symbol.tick_size, -500)
          : offsetPrice(symbol.ask, symbol.price_scale, symbol.tick_size, 500);
      const tp =
        side === "buy"
          ? offsetPrice(symbol.ask, symbol.price_scale, symbol.tick_size, 500)
          : offsetPrice(symbol.bid, symbol.price_scale, symbol.tick_size, -500);
      payload.sl = sl;
      payload.tp = tp;
    }
    const key = `k6-${data.runId}-${__VU}-${__ITER}`;
    postOrder(data, headers, payload, key);
    return;
  }

  if (op === "quotes") {
    const res = workloadHttp.get(`${BASE_URL}/v1/quotes?symbols=${encodeURIComponent(symbol.symbol)}`, {
      headers,
      tags: { op: "quotes" },
    });
    quotesRequests.add(1);
    quotesLatency.add(res.timings.duration);
    const rows = CLIENT && bodyOf(res);
    const q = Array.isArray(rows) && rows.length === 1 && rows[0];
    checkResponse(res, "quotes", !CLIENT || Boolean(q && q.symbol === symbol.symbol && q.symbol_id === symbol.symbol_id &&
      q.stale === false && positiveDecimal(q.bid) && positiveDecimal(q.ask) && Number(q.ask) >= Number(q.bid)));
    return;
  }

  if (op === "account") {
    const res = workloadHttp.get(`${BASE_URL}/v1/accounts/${data.accountId}`, {
      headers,
      tags: { op: "account" },
    });
    accountRequests.add(1);
    accountLatency.add(res.timings.duration);
    checkResponse(res, "account", !CLIENT || Boolean(validAccount(bodyOf(res), data.accountId)));
    return;
  }

  const res = workloadHttp.get(`${BASE_URL}/v1/accounts/${data.accountId}/positions`, {
    headers,
    tags: { op: "positions" },
  });
  positionsRequests.add(1);
  positionsLatency.add(res.timings.duration);
  const rows = CLIENT && bodyOf(res);
  checkResponse(res, "positions", !CLIENT || (Array.isArray(rows) && rows.every((p) => p &&
    data.symbols.some((s) => s.symbol_id === p.symbol_id && s.symbol === p.symbol) && ["buy", "sell"].includes(p.side) &&
    positiveDecimal(p.qty) && positiveDecimal(p.entry_price) && positiveDecimal(p.mark_price))));
}

export default function (data) {
  // An interrupted last request can hide behind k6's extra arrival at the duration boundary.
  if (STRICT) unfinishedRequests.add(1);
  try {
    runIteration(data);
    if (STRICT) unfinishedRequests.add(-1);
  } catch (err) {
    // k6 logs a VU exception but does not fail the run for it.
    loadErrors.add(1);
    throw err;
  }
}

function valuesOf(data, name) {
  const metric = data.metrics[name];
  return metric && metric.values ? metric.values : {};
}

function countOf(data, name) {
  const values = valuesOf(data, name);
  return typeof values.count === "number" ? values.count : 0;
}

function gaugeMax(data, name) {
  const values = valuesOf(data, name);
  if (typeof values.max === "number") return values.max;
  if (typeof values.value === "number") return values.value;
  return null;
}

function trendReport(data, name) {
  const values = valuesOf(data, name);
  const percentile = (key) => (typeof values[key] === "number" ? values[key] : null);
  return {
    count: countOf(data, name),
    p50_ms: values["p(50)"] ?? percentile("med"),
    p90_ms: percentile("p(90)"),
    p95_ms: percentile("p(95)"),
    p99_ms: percentile("p(99)"),
    p999_ms: percentile("p(99.9)"),
    max_ms: percentile("max"),
    mean_ms: percentile("avg"),
  };
}

export function handleSummary(data) {
  const elapsedMs = CLIENT ? gaugeMax(data, "measured_return_since_start_ms") :
    data.state && typeof data.state.testRunDurationMs === "number"
      ? data.state.testRunDurationMs
      : 0;
  const elapsedSeconds = elapsedMs > 0 ? elapsedMs / 1000 : (CLIENT ? null : 1);
  const requests = CLIENT ? countOf(data, "measured_responses") :
    countOf(data, "order_requests") +
    countOf(data, "quotes_requests") +
    countOf(data, "account_requests") +
    countOf(data, "positions_requests");
  const errors = countOf(data, "load_errors");
  const errorCodes = {};
  for (const code of ERROR_CODES) {
    const count = countOf(data, `error_${code.toLowerCase()}`);
    if (count > 0) errorCodes[code] = count;
  }
  const dropped = countOf(data, "dropped_iterations");
  const report = {
    profile: PROFILE,
    mode: MODE,
    workload: WORKLOAD,
    executor:
      MODE === "vus"
        ? "constant-vus"
        : MODE === "stress"
          ? "ramping-arrival-rate"
          : "constant-arrival-rate",
    stages:
      MODE === "vus"
        ? [{ target_vus: VUS, duration: DURATION }]
        : MODE === "stress"
          ? STRESS_STAGES.map((stage) => ({
              target_rps: stage.target,
              duration: stage.duration,
            }))
          : [{ target_rps: RATE, duration: DURATION }],
    configured_vus: MODE === "vus" ? VUS : null,
    hardware: __ENV.PERF_HARDWARE || "dev",
    runner: __ENV.PERF_RUNNER || "docker",
    topology: __ENV.PERF_TOPOLOGY || null,
    storage: __ENV.PERF_STORAGE || null,
    cpu_settings: __ENV.PERF_CPU_SETTINGS || null,
    state_fixture: __ENV.PERF_STATE || null,
    client_cpus: __ENV.CLIENT_CPUS || null,
    client_placement: __ENV.PERF_CLIENT_PLACEMENT || null,
    warmup_duration: __ENV.LOADTEST_WARMUP_DURATION || "0s",
    configured_order_share: ORDER_SHARE,
    cpus: __ENV.PERF_CPUS || "",
    memory_limit_mb: __ENV.PERF_MEM_MB ? Number(__ENV.PERF_MEM_MB) : null,
    git_sha: __ENV.PERF_GIT_SHA || "",
    k6_image: __ENV.LOADTEST_K6_IMAGE || "",
    configured_pre_vus: PRE_VUS,
    configured_max_vus: MAX_VUS,
    elapsed_seconds: elapsedSeconds,
    requests,
    actual_mix: {
      order_calls: countOf(data, "order_requests"),
      local_view_gets: requests - countOf(data, "order_requests"),
      order_call_pct: requests ? 100 * countOf(data, "order_requests") / requests : null,
    },
    expected_requests: expectedRequests,
    completed_iterations: countOf(data, "iterations"),
    unfinished_requests: countOf(data, "unfinished_requests"),
    dropped_iterations: dropped,
    throughput_rps: elapsedSeconds ? requests / elapsedSeconds : null,
    errors,
    error_codes: errorCodes,
    vus_peak: gaugeMax(data, "vus"),
    vus_max: gaugeMax(data, "vus_max"),
    latency_ms: trendReport(data, CLIENT ? "measured_duration" : "http_req_duration"),
    http_req_blocked_ms: trendReport(data, CLIENT ? "measured_blocked" : "http_req_blocked"),
    http_req_connecting_ms: trendReport(data, CLIENT ? "measured_connecting" : "http_req_connecting"),
    http_req_tls_handshaking_ms: trendReport(data, CLIENT ? "measured_tls_handshaking" : "http_req_tls_handshaking"),
    order_ack_ms: trendReport(data, "order_ack_latency"),
    fresh_order_ack_ms: trendReport(data, "fresh_order_ack_latency"),
    fresh_order_samples: countOf(data, "fresh_order_samples"),
    order_modify_ms: trendReport(data, "order_modify_latency"),
    order_cancel_ms: trendReport(data, "order_cancel_latency"),
    operations: {
      order: {
        requests: countOf(data, "order_requests"),
        place_requests: countOf(data, "order_place_requests"),
        modify_requests: countOf(data, "order_modify_requests"),
        cancel_requests: countOf(data, "order_cancel_requests"),
        idempotent_replays: countOf(data, "idempotent_replays"),
        retry_requests: countOf(data, "order_retry_requests"),
        retry_latency_ms: trendReport(data, "retry_order_ack_latency"),
        latency_ms: trendReport(data, "order_ack_latency"),
        modify_latency_ms: trendReport(data, "order_modify_latency"),
        cancel_latency_ms: trendReport(data, "order_cancel_latency"),
      },
      quotes: {
        requests: countOf(data, "quotes_requests"),
        latency_ms: trendReport(data, "quotes_latency"),
      },
      account: {
        requests: countOf(data, "account_requests"),
        latency_ms: trendReport(data, "account_latency"),
      },
      positions: {
        requests: countOf(data, "positions_requests"),
        latency_ms: trendReport(data, "positions_latency"),
      },
    },
    checks: valuesOf(data, "checks"),
  };
  if (CLIENT) Object.assign(report, {
    response_validation: STATUS_ONLY ? "status-only; not a semantic qualification" : "full",
    issued_requests: countOf(data, "issued_requests"),
    ...(windowStart ? { scenario_start_unix_ms: gaugeMax(data, "qualification_scenario_start_ms") } : {}),
    returned_requests: requests,
    transport_error_returns: countOf(data, "transport_error_returns"),
    elapsed_basis: "scenario start to last measured HTTP call return, including drain; excludes setup",
    configured_inflight_cap: INFLIGHT,
    requested_distinct_accounts: ACCOUNT_COUNT,
    measured_distinct_accounts: ACCOUNT_COUNT === 1 ? Number(countOf(data, "issued_requests") > 0) :
      Array.from({ length: ACCOUNT_COUNT }, (_, i) => countOf(data, `issued_requests{credential_slot:${i}}`)).filter(Boolean).length,
    positive_connecting_requests: countOf(data, "positive_connecting_requests"),
    zero_connecting_requests: countOf(data, "zero_connecting_requests"),
    ...(lateConnecting ? {
      positive_connecting_issued_at_or_after_200ms: countOf(data, "positive_connecting_issued_at_or_after_200ms"),
      iteration_duration_ms: trendReport(data, "iteration_duration"),
    } : {}),
    connection_diagnostic: "Measured k6 connecting durations, not connection counts. Zero can include a first connection; use responder socket counts to prove reuse.",
  });
  return { stdout: `${JSON.stringify(report)}\n` };
}
