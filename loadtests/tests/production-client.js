// Exercise the real setup, selector, validation, counters and thresholds without sockets.
import http from "k6/http";
import crypto from "k6/crypto";
import exec from "k6/execution";
import iteration, { setup, options as client, handleSummary } from "../main.js";
export { setup, handleSummary };

const fault = __ENV.FIXTURE;
export const options = { iterations: fault === "short" ? 99 : 100, vus: 1, thresholds: client.thresholds,
  summaryTrendStats: client.summaryTrendStats };
const spec = { symbol: "EURUSD", symbol_id: 1001, price_scale: 5, tick_size: "0.00001", min_qty: "0.01" };
const quote = { symbol: spec.symbol, symbol_id: spec.symbol_id, stale: false, bid: "1.08421", ask: "1.08433" };
const orders = new Map(), keys = new Map();
let logins = 0, calls = 0;
// Fourth request connects, is issued at 199 ms and returns at 200 ms.
if (fault === "cutoff") Date.now = () => exec.scenario.startTime + (calls < 4 ? 199 : 200);

function response(params, body, status = 200) {
  const setupCall = params.tags.op === "setup";
  if (setupCall && params.responseType !== "text") throw Error("setup must retain JSON bodies");
  if (params.headers["X-Relia-Run"] !== (setupCall ? undefined : __ENV.LOADTEST_RUN_ID)) throw Error("bad phase tag");
  if (params.headers.Connection !== undefined) throw Error("unexpected Connection header");
  if (!setupCall) calls++;
  if (calls === 1 && fault === "interrupted") throw Error("simulated interrupted call");
  const timings = { duration: setupCall ? 90 : 2, blocked: 0, connecting: !setupCall && calls % 4 === 0 ? 3 : 0, tls_handshaking: 0 };
  const discarded = client.discardResponseBodies && params.responseType !== "text";
  return { status: !setupCall && calls === 1 && fault === "transport" ? 0 : status, json: () => discarded ? null : body, timings };
}

function account(params) {
  const token = params.headers.Authorization;
  if (!/^Bearer test-\d+$/.test(token)) throw Error("missing test session");
  return { account_id: Number(token.slice(12)), currency: "USD", status: "active", balance: "10.00", equity: "10.00", free_margin: "10.00" };
}

http.post = (url, raw, params) => {
  const p = JSON.parse(raw);
  if (url.endsWith("/login")) {
    const id = fault === "alias" ? 1 : ++logins;
    const credentialOK = __ENV.LOADTEST_CREDENTIALS_FILE === undefined || p.password === `${p.email}-fixture`;
    return response(params, { token: `test-${id}`, account_id: id }, credentialOK ? 200 : 401);
  }
  const acct = account(params), key = params.headers["Idempotency-Key"];
  if (!key.startsWith(`k6-${__ENV.LOADTEST_RUN_ID}-`)) throw Error("wrong key namespace");
  if (keys.has(key)) {
    const prev = keys.get(key);
    if (prev.raw !== raw || prev.account.account_id !== acct.account_id) throw Error("changed replay request");
    const order = { ...prev.order };
    if (fault === "retry_id") order.order_id++;
    if (fault === "retry_deal") order.deal_id++;
    if (fault === "retry_price") order.fill_price = "9.00";
    return response(params, { order, account: acct });
  }
  const limit = p.order_type === "limit", id = orders.size + 1;
  const order = { ...p, order_id: id, symbol_id: spec.symbol_id, client_order_id: `web-${crypto.sha256(key, "hex").slice(0, 12)}`,
    reject_code: null, sl: p.sl ?? null, tp: p.tp ?? null, state: limit ? "pending" : "filled",
    deal_id: limit ? null : id, fill_price: limit ? null : "1.08433" };
  orders.set(id, { order, account: acct });
  keys.set(key, { order, account: acct, raw });
  if (fault === "wrong_key") order.client_order_id = "web-000000000000";
  if (fault === "missing_deal") order.deal_id = null;
  return response(params, { order, account: acct });
};

http.request = (method, url, raw, params) => {
  const row = orders.get(Number(url.split("/").pop()));
  if (row.account.account_id !== account(params).account_id) throw Error("wrong mutation owner");
  if (method === "PATCH") row.order.limit_price = JSON.parse(raw).limit_price;
  if (method === "DELETE") row.order.state = "cancelled";
  return response(params, fault === "wrong_mutation" ? { ...row, order: { ...row.order, order_id: 0 } } : row);
};

http.get = (url, params) => {
  if (url.endsWith("/_control/stats")) {
    if (params.responseType !== "text") throw Error("responder identity needs a body");
    return { status: 200, json: () => ({ run_id: fault === "wrong_responder" ? null : __ENV.LOADTEST_RUN_ID, observed_requests: 0 }) };
  }
  const acct = account(params);
  if (url.endsWith("/symbols")) return response(params, [spec]);
  if (url.includes("/quotes")) return response(params, fault === "bad_quote" && params.tags.op !== "setup" ? [{ ...quote, stale: true }] : [quote]);
  if (!url.includes(`/accounts/${acct.account_id}`)) throw Error("wrong account URL");
  if (url.endsWith("/positions")) return response(params, fault === "bad_positions" ? [{}] : []);
  return response(params, fault === "bad_account" ? { account_id: acct.account_id } : acct);
};

export default iteration;
