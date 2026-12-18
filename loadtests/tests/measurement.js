// Offline fixtures. Use main.js unchanged, including its k6 threshold expressions.
import http from "k6/http";
import { check } from "k6";
import { Counter, Trend } from "k6/metrics";
import iteration, { setup as login, options as actual, handleSummary } from "../main.js";

const fixture = __ENV.FIXTURE;
const mix = fixture === "mix";
export const options = {
  iterations: mix ? 100 : 1,
  vus: 1,
  summaryTrendStats: actual.summaryTrendStats,
  thresholds: actual.thresholds,
};
export { handleSummary };

const spec = { symbol: "EURUSD", symbol_id: 1001, price_scale: 5, tick_size: "0.00001", min_qty: "0.01" };
const quote = { symbol: spec.symbol, symbol_id: spec.symbol_id, stale: false, bid: "1.08421", ask: "1.08433" };
const response = (status, body, duration = 1) => ({ status, json: () => body, timings: { duration } });
const ok = (id, state, ms) => response(200, { order: { order_id: id, state } }, ms);
const keys = new Map();
let posts = 0;
http.post = (url, payload, params) => {
  if (url.endsWith("/login")) return response(200, { account_id: 1, token: "fixture" });
  const key = params.headers["Idempotency-Key"];
  if (keys.has(key)) return ok(keys.get(key), "filled", 8);
  keys.set(key, ++posts);
  if (posts === 1) return response(429, { code: "RATE_LIMITED" }, 12);
  if (posts === 2) return response(200, {}, 15);
  return ok(posts, JSON.parse(payload).order_type === "limit" ? "pending" : "filled", 1.2);
};
http.request = (method, url) => ok(Number(url.split("/").pop()), method === "DELETE" ? "cancelled" : "pending", 9);
http.get = (url) => {
  if (url.endsWith("/symbols")) return response(200, fixture === "no_symbols" ? [] : [spec]);
  if (url.includes("/quotes")) return response(200, fixture === "no_quotes" ? [] : [quote]);
  return response(200, []);
};
export const setup = login;

const fresh = new Trend("fresh_order_ack_latency", true);
const totals = {};
for (const name of ["fresh_order_samples", "iterations", "measured_responses", "load_errors", "dropped_iterations",
  "unfinished_requests", "order_retry_requests", "order_modify_requests", "order_cancel_requests", "quotes_requests",
  "account_requests", "positions_requests"]) totals[name] = new Counter(name);

export default function (data) {
  if (mix) return iteration(data);

  // Synthetic observations at both inclusive limits. Only counters simulate a full schedule.
  if (fixture !== "empty") {
    for (let i = 0; i < 100; i++) fresh.add(i < 90 ? (fixture === "median" ? 1.201 : 1.2) : (fixture === "tail" ? 5.001 : 5));
    totals.fresh_order_samples.add(fixture === "few" ? 19999 : 20000);
  }
  totals.iterations.add(fixture === "short" ? 59998 : 59999); // k6 adds the one real iteration.
  totals.measured_responses.add(fixture === "partial" ? 59999 : 60000);
  totals.dropped_iterations.add(fixture === "drop" ? 1 : 0);
  totals.unfinished_requests.add(fixture === "unfinished" ? 1 : 0);
  totals.load_errors.add(fixture === "error" ? 1 : 0);
  for (const name of ["order_retry_requests", "order_modify_requests", "order_cancel_requests", "quotes_requests",
    "account_requests", "positions_requests"]) totals[name].add(fixture === "missing_retry" && name === "order_retry_requests" ? 0 : 1);
  check(data, { "fixture ran": () => true });
}
