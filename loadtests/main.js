import http from "k6/http";
import { check } from "k6";
import { Counter, Trend } from "k6/metrics";

const MODE = __ENV.LOADTEST_MODE || "load";
const WORKLOAD = __ENV.LOADTEST_WORKLOAD || "mixed";
const BASE_URL = __ENV.BASE_URL || "http://127.0.0.1:18080";
const EMAIL = __ENV.LOADGEN_EMAIL || "trader@relia.local";
const PASSWORD = __ENV.LOADGEN_PASSWORD || "relia-loadtest-pass";
const ORDER_SHARE = Number(__ENV.LOADTEST_ORDER_SHARE || 60);
const RATE = Number(__ENV.LOADTEST_RATE || 200);
const DURATION = __ENV.LOADTEST_DURATION || "10s";
const PRE_VUS = Number(__ENV.LOADTEST_PRE_VUS || 200);
const MAX_VUS = Number(__ENV.LOADTEST_MAX_VUS || 400);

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
  thresholds:
    MODE === "load"
      ? {
          checks: ["rate>0.99"],
          "order_ack_latency": ["p(99)<5000"],
          dropped_iterations: ["count<1"],
        }
      : {},
};

const orderAck = new Trend("order_ack_latency", true);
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

export function setup() {
  const login = http.post(
    `${BASE_URL}/v1/auth/login`,
    JSON.stringify({ email: EMAIL, password: PASSWORD }),
    { headers: { "Content-Type": "application/json" }, tags: { op: "setup" } },
  );
  if (login.status !== 200) {
    throw new Error(`login failed: status=${login.status} body=${login.body}`);
  }
  const loginBody = login.json();
  const headers = { Authorization: `Bearer ${loginBody.token}` };
  const symbolsRes = http.get(`${BASE_URL}/v1/symbols`, {
    headers,
    tags: { op: "setup" },
  });
  let symbols = [];
  if (symbolsRes.status === 200) {
    try {
      symbols = symbolsRes.json().map((spec) => ({
        symbol: spec.symbol,
        symbol_id: spec.symbol_id,
        price_scale: Number(spec.price_scale),
        tick_size: String(spec.tick_size),
        min_qty: String(spec.min_qty),
        bid: null,
        ask: null,
      }));
    } catch (_) {
      symbols = [];
    }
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
    { headers, tags: { op: "setup" } },
  );
  if (quotesRes.status === 200) {
    try {
      const quotes = quotesRes.json();
      const byId = {};
      for (const quote of quotes) {
        if (quote && quote.symbol) byId[quote.symbol] = quote;
      }
      for (const symbol of symbols) {
        const quote = byId[symbol.symbol];
        if (quote) {
          symbol.bid = String(quote.bid);
          symbol.ask = String(quote.ask);
        }
      }
    } catch (_) {
      // Leave fallback prices null; protected/limit ops will use market fallback.
    }
  }
  return {
    token: loginBody.token,
    accountId: loginBody.account_id,
    symbols,
    runId: `${Date.now()}-${Math.floor(Math.random() * 1_000_000)}`,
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
  if (!errorCounters[code]) code = "OTHER";
  errorCounters[code].add(1);
  return code;
}

function checkOrderResponse(res, label) {
  const ok = check(res, { [`${label} status 200`]: (response) => response.status === 200 });
  if (!ok) recordError(res);
  return ok;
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

function postOrder(headers, payload, idempotencyKey, label) {
  const res = http.post(`${BASE_URL}/v1/orders`, JSON.stringify(payload), {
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
  return { res, ok: checkOrderResponse(res, label) };
}

function advancePendingLimit(data, headers) {
  const pending = vuState.pendingLimit;
  if (!pending) return false;
  if (pending.stage === 1) {
    const nextLimit =
      pending.side === "buy"
        ? offsetPrice(pending.limitPrice, pending.scale, pending.tick, -5)
        : offsetPrice(pending.limitPrice, pending.scale, pending.tick, 5);
    const modify = http.request(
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
    if (checkOrderResponse(modify, "modify")) {
      pending.stage = 2;
      pending.limitPrice = nextLimit;
    } else {
      vuState.pendingLimit = null;
    }
  } else {
    const cancel = http.request("DELETE", `${BASE_URL}/v1/orders/${pending.orderId}`, null, {
      headers: {
        ...headers,
        "Idempotency-Key": `k6-${data.runId}-${__VU}-${pending.orderId}-cancel`,
      },
      tags: { op: "order" },
    });
    orderRequests.add(1);
    orderCancelRequests.add(1);
    orderCancelLatency.add(cancel.timings.duration);
    checkOrderResponse(cancel, "cancel");
    vuState.pendingLimit = null;
  }
  return true;
}

export default function (data) {
  const headers = { Authorization: `Bearer ${data.token}` };

  // One HTTP request per iteration so arrival-rate values are exact HTTP requests/s.
  if (vuState.pendingReplay) {
    const replay = vuState.pendingReplay;
    vuState.pendingReplay = null;
    const result = postOrder(headers, replay.payload, replay.key, "order");
    if (result.ok) idempotentReplays.add(1);
    return;
  }
  if (advancePendingLimit(data, headers)) return;

  const op = chooseOperation();

  if (op === "retry") {
    const symbol = symbolFor(data);
    const side = sideFor();
    const payload = {
      symbol: symbol.symbol,
      side,
      qty: symbol.min_qty,
      order_type: "market",
    };
    const key = `k6-${data.runId}-${__VU}-${__ITER}`;
    const result = postOrder(headers, payload, key, "order");
    if (result.ok) vuState.pendingReplay = { payload, key };
    return;
  }

  if (op === "limit_cycle") {
    const symbol = symbolFor(data);
    const side = sideFor();
    if (!symbol.bid || !symbol.ask) return;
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
    const result = postOrder(headers, payload, key, "order");
    if (!result.ok) return;
    try {
      const orderId = result.res.json().order.order_id;
      if (orderId) {
        vuState.pendingLimit = {
          orderId,
          side,
          limitPrice,
          scale: symbol.price_scale,
          tick: symbol.tick_size,
          stage: 1,
        };
      }
    } catch (_) {
      // Ignore malformed success body; no pending state to clean up.
    }
    return;
  }

  if (op === "market" || op === "protected") {
    const symbol = symbolFor(data);
    const side = sideFor();
    const payload = {
      symbol: symbol.symbol,
      side,
      qty: symbol.min_qty,
      order_type: "market",
    };
    if (op === "protected") {
      if (!symbol.bid || !symbol.ask) return;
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
    postOrder(headers, payload, key, "order");
    return;
  }

  if (op === "quotes") {
    const symbol = symbolFor(data);
    const res = http.get(`${BASE_URL}/v1/quotes?symbols=${encodeURIComponent(symbol.symbol)}`, {
      headers,
      tags: { op: "quotes" },
    });
    quotesRequests.add(1);
    quotesLatency.add(res.timings.duration);
    const ok = check(res, { "quotes status 200": (response) => response.status === 200 });
    if (!ok) recordError(res);
    return;
  }

  if (op === "account") {
    const res = http.get(`${BASE_URL}/v1/accounts/${data.accountId}`, {
      headers,
      tags: { op: "account" },
    });
    accountRequests.add(1);
    accountLatency.add(res.timings.duration);
    const ok = check(res, { "account status 200": (response) => response.status === 200 });
    if (!ok) recordError(res);
    return;
  }

  const res = http.get(`${BASE_URL}/v1/accounts/${data.accountId}/positions`, {
    headers,
    tags: { op: "positions" },
  });
  positionsRequests.add(1);
  positionsLatency.add(res.timings.duration);
  const ok = check(res, { "positions status 200": (response) => response.status === 200 });
  if (!ok) recordError(res);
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
  const elapsedMs =
    data.state && typeof data.state.testRunDurationMs === "number"
      ? data.state.testRunDurationMs
      : 0;
  const elapsedSeconds = elapsedMs > 0 ? elapsedMs / 1000 : 1;
  const requests =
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
    cpus: __ENV.PERF_CPUS || "",
    memory_limit_mb: __ENV.PERF_MEM_MB ? Number(__ENV.PERF_MEM_MB) : null,
    git_sha: __ENV.PERF_GIT_SHA || "",
    k6_image: __ENV.LOADTEST_K6_IMAGE || "",
    configured_pre_vus: PRE_VUS,
    configured_max_vus: MAX_VUS,
    elapsed_seconds: elapsedSeconds,
    requests,
    dropped_iterations: dropped,
    throughput_rps: requests / elapsedSeconds,
    errors,
    error_codes: errorCodes,
    vus_peak: gaugeMax(data, "vus"),
    vus_max: gaugeMax(data, "vus_max"),
    latency_ms: trendReport(data, "http_req_duration"),
    order_ack_ms: trendReport(data, "order_ack_latency"),
    order_modify_ms: trendReport(data, "order_modify_latency"),
    order_cancel_ms: trendReport(data, "order_cancel_latency"),
    operations: {
      order: {
        requests: countOf(data, "order_requests"),
        place_requests: countOf(data, "order_place_requests"),
        modify_requests: countOf(data, "order_modify_requests"),
        cancel_requests: countOf(data, "order_cancel_requests"),
        idempotent_replays: countOf(data, "idempotent_replays"),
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
  return { stdout: `${JSON.stringify(report)}\n` };
}
