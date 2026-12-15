import { useCallback, useEffect, useMemo, useRef, useState } from "react";

import {
  ApiError,
  NetworkError,
  cancelOrder,
  closePosition,
  fetchAccount,
  fetchChallenges,
  fetchOrders,
  fetchPositions,
  fetchQuotes,
  fetchSymbols,
  login,
  logout,
  modifyOrder,
  newIdempotencyKey,
  placeOrder,
} from "./api";
import type { ModifyOrderInput, OrderType, PlaceOrderInput, TimeInForce } from "./api";
import {
  accountStatusLabel,
  estimateMargin,
  formatExpiryMicros,
  formatMarginLevel,
  formatMinor,
  formatPctFromBps,
  formatSignedMoneyString,
  formatUpdateTime,
  groupMoneyString,
  orderStateLabel,
  orderTypeLabel,
  parseDecimal,
  sideLabel,
  timeInForceLabel,
  validatePrice,
  validateQuantity,
} from "./format";
import type {
  AccountView,
  ChallengeView,
  OrderView,
  PositionView,
  QuoteView,
  SymbolView,
} from "./types";

const THEME_KEY = "relia.theme";
const TOKEN_KEY = "relia.token";
const ACCOUNT_KEY = "relia.accountId";

type Theme = "light" | "dark";
type MobileTab = "quotes" | "trade" | "positions" | "orders";
type TicketMessage = { kind: "ok" | "error"; text: string } | null;
type OrderTypeValue = OrderType;
type TimeInForceValue = TimeInForce;
type OrderAction = { kind: "modify" | "cancel"; order: OrderView } | null;

function readTheme(): Theme {
  try {
    return localStorage.getItem(THEME_KEY) === "dark" ? "dark" : "light";
  } catch {
    return "light";
  }
}

function readStoredToken(): string | null {
  try {
    return sessionStorage.getItem(TOKEN_KEY);
  } catch {
    return null;
  }
}

function readStoredAccount(): number | null {
  try {
    const raw = sessionStorage.getItem(ACCOUNT_KEY);
    if (!raw) return null;
    const value = Number(raw);
    return Number.isInteger(value) && value > 0 ? value : null;
  } catch {
    return null;
  }
}

function messageWithCode(err: ApiError): string {
  if (err.message.includes(err.code)) return err.message;
  const suffix = err.code === "INTERNAL" && err.requestId ? ` Request id ${err.requestId}.` : "";
  return `${err.message} Code ${err.code}.${suffix}`;
}

function formatAccountId(id: number): string {
  return `DEMO-${String(id).padStart(5, "0")}`;
}

function usesLimitPrice(orderType: OrderTypeValue): boolean {
  return orderType === "limit" || orderType === "stop_limit";
}

function usesStopPrice(orderType: OrderTypeValue): boolean {
  return orderType === "stop" || orderType === "stop_limit";
}

function parseDateTimeLocalMicros(value: string): number | null {
  if (!value.trim()) return null;
  const ms = Date.parse(value);
  if (Number.isNaN(ms)) return null;
  return ms * 1000;
}

function toDateTimeLocalValue(micros: number | null): string {
  if (!micros) return "";
  const date = new Date(micros / 1000);
  if (Number.isNaN(date.getTime())) return "";
  const pad = (value: number) => String(value).padStart(2, "0");
  return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())}T${pad(date.getHours())}:${pad(date.getMinutes())}`;
}

function referencePriceString(
  spec: SymbolView | undefined,
  quote: QuoteView | undefined,
  side: "buy" | "sell",
  orderType: OrderTypeValue,
  limitPrice: string,
  stopPrice: string,
): string | null {
  if (!spec || !quote) return null;
  const current = side === "buy" ? quote.ask : quote.bid;
  if (usesLimitPrice(orderType)) {
    const limit = parseDecimal(limitPrice, spec.price_scale);
    if (limit !== null && limit > 0n) return limitPrice.trim();
  }
  if (!usesLimitPrice(orderType) && usesStopPrice(orderType)) {
    const stop = parseDecimal(stopPrice, spec.price_scale);
    const currentMinor = parseDecimal(current, spec.price_scale);
    if (stop !== null && stop > 0n && currentMinor !== null && stop > currentMinor) {
      return stopPrice.trim();
    }
  }
  return current;
}

function validateProtectivePrice(
  value: string,
  spec: SymbolView | undefined,
  side: "buy" | "sell",
  reference: string | null,
  label: "stop loss" | "take profit",
): string | null {
  if (!spec || !value.trim()) return null;
  const base = validatePrice(value, spec, false, label);
  if (base) return base;
  if (!reference) return null;
  const price = parseDecimal(value.trim(), spec.price_scale);
  const ref = parseDecimal(reference, spec.price_scale);
  if (price === null || ref === null) return `Enter a valid ${label}.`;
  if (side === "buy") {
    if (label === "stop loss" && price >= ref) return "Stop loss must be below reference price.";
    if (label === "take profit" && price <= ref) return "Take profit must be above reference price.";
  } else {
    if (label === "stop loss" && price <= ref) return "Stop loss must be above reference price.";
    if (label === "take profit" && price >= ref) return "Take profit must be below reference price.";
  }
  return null;
}

function orderDisplayType(order: OrderView): string {
  if (order.parent_order_id !== null) {
    return order.order_type === "stop" ? "Stop loss" : "Take profit";
  }
  return orderTypeLabel(order.order_type);
}

interface OrderFieldEvaluation {
  limitError: string | null;
  stopError: string | null;
  slError: string | null;
  tpError: string | null;
  expiryError: string | null;
  stopsError: string | null;
  expiresMicros: number | null;
  referencePrice: string | null;
}

function evaluateOrderFields(
  spec: SymbolView | undefined,
  quote: QuoteView | undefined,
  side: "buy" | "sell",
  orderType: OrderTypeValue,
  limitPrice: string,
  stopPrice: string,
  timeInForce: TimeInForceValue,
  expiresAt: string,
  nowMicros: number,
  slPrice: string,
  tpPrice: string,
): OrderFieldEvaluation {
  const limitNeeded = usesLimitPrice(orderType);
  const stopNeeded = usesStopPrice(orderType);
  const limitError =
    spec && limitNeeded ? validatePrice(limitPrice, spec, true, "limit price") : null;
  const stopError =
    spec && stopNeeded ? validatePrice(stopPrice, spec, true, "stop price") : null;
  const expiresMicros = timeInForce === "gtd" ? parseDateTimeLocalMicros(expiresAt) : null;
  let expiryError: string | null = null;
  if (timeInForce === "gtd") {
    if (!expiresAt.trim()) expiryError = "Enter a GTD expiry.";
    else if (expiresMicros === null) expiryError = "Enter a valid expiry.";
    else if (expiresMicros <= nowMicros) expiryError = "Expiry must be in the future.";
  }
  let stopsError: string | null = null;
  if (spec && quote && orderType !== "market" && spec.stops_level_ticks > 0) {
    const current = parseDecimal(side === "buy" ? quote.ask : quote.bid, spec.price_scale);
    const tick = parseDecimal(spec.tick_size, spec.price_scale);
    if (current !== null && tick !== null && tick > 0n) {
      const checks: bigint[] = [];
      if (limitNeeded && !limitError) {
        const parsed = parseDecimal(limitPrice, spec.price_scale);
        if (parsed !== null) checks.push(parsed);
      }
      if (stopNeeded && !stopError) {
        const parsed = parseDecimal(stopPrice, spec.price_scale);
        if (parsed !== null) checks.push(parsed);
      }
      const minimum = BigInt(spec.stops_level_ticks) * tick;
      for (const price of checks) {
        const distance = price >= current ? price - current : current - price;
        if (distance < minimum) {
          stopsError = "Price is too close to the current market.";
          break;
        }
      }
    }
  }
  const referencePrice = referencePriceString(spec, quote, side, orderType, limitPrice, stopPrice);
  const slError = validateProtectivePrice(slPrice, spec, side, referencePrice, "stop loss");
  const tpError = validateProtectivePrice(tpPrice, spec, side, referencePrice, "take profit");
  return {
    limitError,
    stopError,
    slError,
    tpError,
    expiryError,
    stopsError,
    expiresMicros,
    referencePrice,
  };
}

function challengePhaseLabel(phase: string): string {
  const labels: Record<string, string> = {
    phase1: "Phase 1",
    phase2: "Phase 2",
    funded: "Funded",
  };
  return labels[phase] ?? phase;
}

function challengeStatusLabel(status: string): string {
  const labels: Record<string, string> = {
    active: "Active",
    passed: "Passed",
    failed: "Failed",
  };
  return labels[status] ?? status;
}

function ruleLabel(code: string): string {
  const labels: Record<string, string> = {
    profit_target: "Profit target",
    max_daily_loss: "Max daily loss",
    max_total_drawdown: "Max total drawdown",
    min_trading_days: "Min trading days",
    consistency: "Consistency",
  };
  return labels[code] ?? code;
}

function ThemeToggle({ theme, onChange }: { theme: Theme; onChange: (theme: Theme) => void }) {
  return (
    <div className="segmented theme-toggle" role="group" aria-label="Theme">
      <button
        type="button"
        className={`seg ${theme === "light" ? "seg-active" : ""}`}
        aria-pressed={theme === "light"}
        onClick={() => onChange("light")}
      >
        Light
      </button>
      <button
        type="button"
        className={`seg ${theme === "dark" ? "seg-active" : ""}`}
        aria-pressed={theme === "dark"}
        onClick={() => onChange("dark")}
      >
        Dark
      </button>
    </div>
  );
}

function LoginScreen({
  busy,
  message,
  theme,
  onTheme,
  onLogin,
}: {
  busy: boolean;
  message: string;
  theme: Theme;
  onTheme: (theme: Theme) => void;
  onLogin: (email: string, password: string) => void;
}) {
  const [email, setEmail] = useState("");
  const [password, setPassword] = useState("");

  return (
    <div className="login-page">
      <div className="login-top">
        <div className="brand-line">
          <span className="wordmark">Relia</span>
          <span className="badge">Demo</span>
        </div>
        <ThemeToggle theme={theme} onChange={onTheme} />
      </div>
      <main className="login-card panel">
        <h1>Sign in</h1>
        <form
          onSubmit={(event) => {
            event.preventDefault();
            onLogin(email, password);
          }}
        >
          <div className="field">
            <label htmlFor="login-email">Login</label>
            <input
              id="login-email"
              name="login"
              className="input"
              type="email"
              autoComplete="username"
              value={email}
              onChange={(event) => setEmail(event.target.value)}
              autoFocus
            />
          </div>
          <div className="field">
            <label htmlFor="login-password">Password</label>
            <input
              id="login-password"
              name="password"
              className="input"
              type="password"
              autoComplete="current-password"
              value={password}
              onChange={(event) => setPassword(event.target.value)}
            />
          </div>
          <button className="btn-submit btn-buy" type="submit" disabled={busy}>
            {busy ? "Signing in." : "Sign in"}
          </button>
          {message ? (
            <p className="form-message" role="alert">
              {message}
            </p>
          ) : null}
        </form>
      </main>
    </div>
  );
}

function TopBar({
  account,
  theme,
  onTheme,
  connected,
  onSignOut,
}: {
  account: AccountView | null;
  theme: Theme;
  onTheme: (theme: Theme) => void;
  connected: boolean;
  onSignOut: () => void;
}) {
  return (
    <header className="topbar">
      <div className="brand-line">
        <span className="wordmark">Relia</span>
        <span className="badge">Demo</span>
      </div>
      {account ? (
        <div className="topbar-account">
          <span className="label">Account</span>
          <span className="mono">{formatAccountId(account.account_id)}</span>
        </div>
      ) : null}
      {account ? (
        <div className="topbar-balance">
          <span className="label">Balance</span>
          <span className="mono">
            {groupMoneyString(account.balance)} {account.currency}
          </span>
        </div>
      ) : null}
      <div className="topbar-right">
        <ThemeToggle theme={theme} onChange={onTheme} />
        <span className={`connection ${connected ? "connection-ok" : "connection-lost"}`} role="status">
          {connected ? "Connected" : "Connection lost"}
        </span>
        <button className="btn-text" type="button" onClick={onSignOut}>
          Sign out
        </button>
      </div>
    </header>
  );
}

function Banner({
  connected,
  stale,
  ageSeconds,
}: {
  connected: boolean;
  stale: boolean;
  ageSeconds: number;
}) {
  if (!connected) {
    return (
      <div className="banner banner-error" role="status">
        Connection lost. Reconnecting.
      </div>
    );
  }
  if (stale) {
    return (
      <div className="banner banner-warning" role="status">
        Quotes are {Math.max(1, ageSeconds)}s old. Trading is paused.
      </div>
    );
  }
  return null;
}

function AccountSummary({ account }: { account: AccountView | null }) {
  if (!account) return null;
  return (
    <section className="panel account-summary" aria-label="Account summary">
      <div className="summary-cell">
        <span className="label">Balance</span>
        <span className="mono summary-value">
          {groupMoneyString(account.balance)} {account.currency}
        </span>
      </div>
      <div className="summary-cell">
        <span className="label">Equity</span>
        <span className="mono summary-value">
          {groupMoneyString(account.equity)} {account.currency}
        </span>
      </div>
      <div className="summary-cell">
        <span className="label">Used margin</span>
        <span className="mono summary-value">{groupMoneyString(account.used_margin)}</span>
      </div>
      <div className="summary-cell">
        <span className="label">Free margin</span>
        <span className="mono summary-value">{groupMoneyString(account.free_margin)}</span>
      </div>
      <div className="summary-cell">
        <span className="label">Margin level</span>
        <span className="mono summary-value">{formatMarginLevel(account.margin_level_bps)}</span>
      </div>
      <div className="summary-cell summary-status">
        <span className="label">Status</span>
        <span className="summary-value">{accountStatusLabel(account.status)}</span>
      </div>
    </section>
  );
}

function ChallengePanel({
  challenge,
  currency,
}: {
  challenge: ChallengeView | null;
  currency: string;
}) {
  return (
    <section className="panel challenge-panel area-challenge" aria-labelledby="challenge-title">
      <div className="panel-head">
        <h2 id="challenge-title">Challenge</h2>
        {challenge ? (
          <span className={`state challenge-state-${challenge.status}`}>
            {challengeStatusLabel(challenge.status)}
          </span>
        ) : null}
      </div>
      {!challenge ? (
        <p className="empty">No active challenge.</p>
      ) : (
        <div className="challenge-grid">
          <div className="summary-cell">
            <span className="label">Phase</span>
            <span className="summary-value">{challengePhaseLabel(challenge.phase)}</span>
          </div>
          <div className="summary-cell">
            <span className="label">Profit progress</span>
            <span className="mono summary-value">
              {formatSignedMoneyString(challenge.profit_progress)} / {groupMoneyString(challenge.profit_target)} {currency}
            </span>
          </div>
          <div className="summary-cell">
            <span className="label">Daily loss limit</span>
            <span className="mono summary-value">
              {groupMoneyString(challenge.max_daily_loss)} {currency}
            </span>
          </div>
          <div className="summary-cell">
            <span className="label">Max drawdown</span>
            <span className="mono summary-value">
              {groupMoneyString(challenge.max_drawdown)} {currency}
            </span>
          </div>
          <div className="summary-cell">
            <span className="label">Trading days</span>
            <span className="mono summary-value">{challenge.trading_days}</span>
          </div>
          <div className="summary-cell">
            <span className="label">Violated rules</span>
            <span className="summary-value">
              {challenge.violated_rules.length === 0
                ? "--"
                : challenge.violated_rules.map(ruleLabel).join(", ")}
            </span>
          </div>
          {challenge.reason ? (
            <div className="challenge-reason">
              <span className="label">Reason</span>
              <span className="summary-value">{challenge.reason}</span>
            </div>
          ) : null}
        </div>
      )}
    </section>
  );
}

function Watchlist({
  symbols,
  quotes,
  selected,
  hideValues,
  onSelect,
  activeForMobile,
}: {
  symbols: SymbolView[];
  quotes: Record<number, QuoteView>;
  selected: string;
  hideValues: boolean;
  onSelect: (symbol: string) => void;
  activeForMobile: boolean;
}) {
  return (
    <section className={`panel watchlist area-watch ${activeForMobile ? "panel-active" : ""}`} aria-labelledby="watchlist-title">
      <div className="panel-head">
        <h2 id="watchlist-title">Watchlist</h2>
      </div>
      {symbols.length === 0 ? (
        <p className="empty">No symbols available.</p>
      ) : (
        <div className="watch-table" role="table" aria-label="Watchlist">
          <div className="watch-row watch-head" role="row">
            <span role="columnheader">Symbol</span>
            <span role="columnheader" className="num">Bid</span>
            <span role="columnheader" className="num">Ask</span>
            <span role="columnheader" className="num">Chg</span>
          </div>
          {symbols.map((symbol) => {
            const quote = quotes[symbol.symbol_id];
            const change = quote ? quote.change_bps : 0;
            const isSelected = selected === symbol.symbol;
            return (
              <button
                key={symbol.symbol}
                type="button"
                role="row"
                className={`watch-row watch-data ${isSelected ? "watch-selected" : ""}`}
                aria-pressed={isSelected}
                onClick={() => onSelect(symbol.symbol)}
              >
                <span className="watch-symbol" role="cell">
                  {symbol.symbol}
                </span>
                <span className="num mono" role="cell">
                  {hideValues || !quote ? "--" : quote.bid}
                </span>
                <span className="num mono" role="cell">
                  {hideValues || !quote ? "--" : quote.ask}
                </span>
                <span
                  className={`num mono ${hideValues ? "" : change > 0 ? "pos" : change < 0 ? "neg" : ""}`}
                  role="cell"
                >
                  {hideValues || !quote ? "--" : formatPctFromBps(change)}
                </span>
              </button>
            );
          })}
        </div>
      )}
    </section>
  );
}

function QuoteHeader({
  spec,
  quote,
  hideValues,
  activeForMobile,
}: {
  spec: SymbolView | undefined;
  quote: QuoteView | undefined;
  hideValues: boolean;
  activeForMobile: boolean;
}) {
  const symbolName = spec?.symbol ?? "--";
  const change = quote ? quote.change_bps : 0;
  return (
    <section className={`panel quote-panel area-quote ${activeForMobile ? "panel-active" : ""}`} aria-label="Selected symbol quote">
      <div className="quote-head">
        <div className="quote-title">
          <h2>{symbolName}</h2>
          <span className="quote-name">{spec?.display_name ?? ""}</span>
          <span className="badge">Demo</span>
        </div>
        <div className="quote-updated">
          <span className="label">Updated</span>
          <span className="mono">{quote ? formatUpdateTime(quote.last_update_micros) : "--"}</span>
        </div>
      </div>
      <div className="quote-grid">
        <div>
          <span className="label">Bid</span>
          <span className="mono quote-number">{hideValues || !quote ? "--" : quote.bid}</span>
        </div>
        <div>
          <span className="label">Ask</span>
          <span className="mono quote-number">{hideValues || !quote ? "--" : quote.ask}</span>
        </div>
        <div>
          <span className="label">Spread</span>
          <span className="mono quote-number">{hideValues || !quote ? "--" : quote.spread}</span>
        </div>
        <div>
          <span className="label">Change</span>
          <span className={`mono quote-number ${hideValues ? "" : change > 0 ? "pos" : change < 0 ? "neg" : ""}`}>
            {hideValues || !quote ? "--" : formatPctFromBps(change)}
          </span>
        </div>
      </div>
    </section>
  );
}

function OrderTicket({
  spec,
  quote,
  account,
  side,
  qty,
  qtyError,
  orderType,
  limitPrice,
  stopPrice,
  slPrice,
  tpPrice,
  timeInForce,
  expiresAt,
  nowMicros,
  quoteStale,
  connected,
  submitting,
  message,
  onSide,
  onQty,
  onOrderType,
  onLimitPrice,
  onStopPrice,
  onSlPrice,
  onTpPrice,
  onTimeInForce,
  onExpiresAt,
  onSubmit,
  activeForMobile,
}: {
  spec: SymbolView | undefined;
  quote: QuoteView | undefined;
  account: AccountView | null;
  side: "buy" | "sell";
  qty: string;
  qtyError: string | null;
  orderType: OrderTypeValue;
  limitPrice: string;
  stopPrice: string;
  slPrice: string;
  tpPrice: string;
  timeInForce: TimeInForceValue;
  expiresAt: string;
  nowMicros: number;
  quoteStale: boolean;
  connected: boolean;
  submitting: boolean;
  message: TicketMessage;
  onSide: (side: "buy" | "sell") => void;
  onQty: (qty: string) => void;
  onOrderType: (orderType: OrderTypeValue) => void;
  onLimitPrice: (price: string) => void;
  onStopPrice: (price: string) => void;
  onSlPrice: (price: string) => void;
  onTpPrice: (price: string) => void;
  onTimeInForce: (tif: TimeInForceValue) => void;
  onExpiresAt: (value: string) => void;
  onSubmit: () => void;
  activeForMobile: boolean;
}) {
  const price = quote ? (side === "buy" ? quote.ask : quote.bid) : null;
  const qtyMinor = spec ? parseDecimal(qty, spec.qty_scale) : null;
  const evaluation = evaluateOrderFields(
    spec,
    quote,
    side,
    orderType,
    limitPrice,
    stopPrice,
    timeInForce,
    expiresAt,
    nowMicros,
    slPrice,
    tpPrice,
  );
  const referencePrice = evaluation.referencePrice;
  const margin =
    spec && referencePrice && qtyMinor !== null && qtyMinor > 0n
      ? estimateMargin(referencePrice, spec.price_scale, qtyMinor, spec.contract_size, account?.leverage ?? 1)
      : null;
  const accountActive = account?.status === "active";
  const validQty = spec ? qtyError === null && qty.trim() !== "" && qtyMinor !== null && qtyMinor > 0n : false;
  const fieldError =
    evaluation.limitError ??
    evaluation.stopError ??
    evaluation.slError ??
    evaluation.tpError ??
    evaluation.expiryError ??
    evaluation.stopsError;
  const canSubmit = Boolean(
    connected &&
      !quoteStale &&
      spec &&
      quote &&
      accountActive &&
      validQty &&
      fieldError === null &&
      spec.session_status === "open" &&
      !spec.frozen &&
      !submitting,
  );
  const label = submitting
    ? "Placing order."
    : spec && validQty
      ? `${side === "buy" ? "Buy" : "Sell"} ${qty.trim()} ${spec.symbol}`
      : `${side === "buy" ? "Buy" : "Sell"}${spec ? ` ${spec.symbol}` : ""}`;
  let disabledReason: string | null = null;
  if (!connected) disabledReason = "Trading paused while disconnected.";
  else if (quoteStale || !quote) disabledReason = "Trading paused while quotes are stale.";
  else if (spec && spec.session_status !== "open") disabledReason = `${spec.symbol} is closed. Trading resumes when the session opens.`;
  else if (spec?.frozen) disabledReason = `Trading in ${spec.symbol} is paused.`;
  else if (account && !accountActive) disabledReason = "Account is not active.";
  else if (submitting) disabledReason = "Placing order.";

  const limitNeeded = usesLimitPrice(orderType);
  const stopNeeded = usesStopPrice(orderType);
  const limitDisabled = submitting || !limitNeeded;
  const stopDisabled = submitting || !stopNeeded;
  const limitDisabledReason =
    orderType === "market"
      ? "Disabled for market orders."
      : !limitNeeded
        ? "Disabled for stop orders."
        : "";
  const stopDisabledReason =
    orderType === "market"
      ? "Disabled for market orders."
      : !stopNeeded
        ? "Disabled for limit orders."
        : "";
  const expiryDisabled = submitting || timeInForce !== "gtd";

  return (
    <section className={`panel ticket area-ticket ${activeForMobile ? "panel-active" : ""}`} aria-labelledby="ticket-title">
      <div className="panel-head">
        <h2 id="ticket-title">Order ticket</h2>
        <span className="symbol-tag mono">{spec?.symbol ?? "--"}</span>
      </div>
      <div className="field">
        <span className="label" id="side-label">Side</span>
        <div className="segmented side-toggle" role="group" aria-labelledby="side-label">
          <button
            type="button"
            className={`seg side-buy ${side === "buy" ? "side-buy-active" : ""}`}
            aria-pressed={side === "buy"}
            disabled={submitting}
            onClick={() => onSide("buy")}
          >
            Buy
          </button>
          <button
            type="button"
            className={`seg side-sell ${side === "sell" ? "side-sell-active" : ""}`}
            aria-pressed={side === "sell"}
            disabled={submitting}
            onClick={() => onSide("sell")}
          >
            Sell
          </button>
        </div>
      </div>
      <div className="field">
        <span className="label" id="order-type-label">Order type</span>
        <div className="segmented order-type-toggle" role="group" aria-labelledby="order-type-label">
          {(
            [
              ["market", "Market"],
              ["limit", "Limit"],
              ["stop", "Stop"],
              ["stop_limit", "Stop limit"],
            ] as [OrderTypeValue, string][]
          ).map(([value, text]) => (
            <button
              key={value}
              type="button"
              className={`seg ${orderType === value ? "seg-active" : ""}`}
              aria-pressed={orderType === value}
              disabled={submitting}
              onClick={() => onOrderType(value)}
            >
              {text}
            </button>
          ))}
        </div>
      </div>
      <div className="field">
        <label htmlFor="order-qty">Quantity</label>
        <input
          id="order-qty"
          className="input mono"
          type="text"
          inputMode="decimal"
          autoComplete="off"
          value={qty}
          disabled={submitting}
          aria-invalid={qtyError ? true : undefined}
          aria-describedby={qtyError ? "qty-help qty-error" : "qty-help"}
          onChange={(event) => onQty(event.target.value)}
        />
        <div id="qty-help" className="hint">
          {spec ? `${spec.min_qty} to ${spec.max_qty}, step ${spec.qty_step}` : "--"}
        </div>
        {qtyError ? (
          <div id="qty-error" className="error-text" role="alert">
            {qtyError}
          </div>
        ) : null}
      </div>
      <div className="field">
        <label htmlFor="order-limit-price">Limit price</label>
        <input
          id="order-limit-price"
          className="input mono"
          type="text"
          inputMode="decimal"
          autoComplete="off"
          value={limitPrice}
          disabled={limitDisabled}
          aria-invalid={evaluation.limitError ? true : undefined}
          aria-describedby={evaluation.limitError ? "limit-help limit-error" : "limit-help"}
          onChange={(event) => onLimitPrice(event.target.value)}
        />
        <div id="limit-help" className="hint">
          {limitNeeded ? (spec ? `Scale ${spec.price_scale}, tick ${spec.tick_size}.` : "--") : limitDisabledReason}
        </div>
        {evaluation.limitError ? (
          <div id="limit-error" className="error-text" role="alert">
            {evaluation.limitError}
          </div>
        ) : null}
      </div>
      <div className="field">
        <label htmlFor="order-stop-price">Stop price</label>
        <input
          id="order-stop-price"
          className="input mono"
          type="text"
          inputMode="decimal"
          autoComplete="off"
          value={stopPrice}
          disabled={stopDisabled}
          aria-invalid={evaluation.stopError ? true : undefined}
          aria-describedby={evaluation.stopError ? "stop-help stop-error" : "stop-help"}
          onChange={(event) => onStopPrice(event.target.value)}
        />
        <div id="stop-help" className="hint">
          {stopNeeded ? (spec ? `Scale ${spec.price_scale}, tick ${spec.tick_size}.` : "--") : stopDisabledReason}
        </div>
        {evaluation.stopError ? (
          <div id="stop-error" className="error-text" role="alert">
            {evaluation.stopError}
          </div>
        ) : null}
        {evaluation.stopsError ? (
          <div className="error-text" role="alert">
            {evaluation.stopsError}
          </div>
        ) : null}
      </div>
      <div className="protective-grid">
        <div className="field">
          <label htmlFor="order-sl">Stop loss</label>
          <input
            id="order-sl"
            className="input mono"
            type="text"
            inputMode="decimal"
            autoComplete="off"
            value={slPrice}
            disabled={submitting}
            aria-invalid={evaluation.slError ? true : undefined}
            aria-describedby={evaluation.slError ? "sl-help sl-error" : "sl-help"}
            onChange={(event) => onSlPrice(event.target.value)}
          />
          <div id="sl-help" className="hint">
            Optional. {side === "buy" ? "Below reference." : "Above reference."}
          </div>
          {evaluation.slError ? (
            <div id="sl-error" className="error-text" role="alert">
              {evaluation.slError}
            </div>
          ) : null}
        </div>
        <div className="field">
          <label htmlFor="order-tp">Take profit</label>
          <input
            id="order-tp"
            className="input mono"
            type="text"
            inputMode="decimal"
            autoComplete="off"
            value={tpPrice}
            disabled={submitting}
            aria-invalid={evaluation.tpError ? true : undefined}
            aria-describedby={evaluation.tpError ? "tp-help tp-error" : "tp-help"}
            onChange={(event) => onTpPrice(event.target.value)}
          />
          <div id="tp-help" className="hint">
            Optional. {side === "buy" ? "Above reference." : "Below reference."}
          </div>
          {evaluation.tpError ? (
            <div id="tp-error" className="error-text" role="alert">
              {evaluation.tpError}
            </div>
          ) : null}
        </div>
      </div>
      <div className="field">
        <span className="label" id="tif-label">Time in force</span>
        <div className="segmented tif-toggle" role="group" aria-labelledby="tif-label">
          {(
            [
              ["gtc", "GTC"],
              ["day", "Day"],
              ["gtd", "GTD"],
            ] as [TimeInForceValue, string][]
          ).map(([value, text]) => (
            <button
              key={value}
              type="button"
              className={`seg ${timeInForce === value ? "seg-active" : ""}`}
              aria-pressed={timeInForce === value}
              disabled={submitting}
              onClick={() => onTimeInForce(value)}
            >
              {text}
            </button>
          ))}
        </div>
      </div>
      <div className="field">
        <label htmlFor="order-expiry">GTD expiry</label>
        <input
          id="order-expiry"
          className="input mono"
          type="datetime-local"
          value={expiresAt}
          disabled={expiryDisabled}
          aria-invalid={evaluation.expiryError ? true : undefined}
          aria-describedby={evaluation.expiryError ? "expiry-help expiry-error" : "expiry-help"}
          onChange={(event) => onExpiresAt(event.target.value)}
        />
        <div id="expiry-help" className="hint">
          {timeInForce === "gtd" ? "Local date and time for the order expiry." : "Disabled for GTC and Day."}
        </div>
        {evaluation.expiryError ? (
          <div id="expiry-error" className="error-text" role="alert">
            {evaluation.expiryError}
          </div>
        ) : null}
      </div>
      <dl className="ticket-stats">
        <div>
          <dt>Price</dt>
          <dd className="mono">{quoteStale || !price ? "--" : price}</dd>
        </div>
        <div>
          <dt>Reference price</dt>
          <dd className="mono">{quoteStale || !referencePrice ? "--" : referencePrice}</dd>
        </div>
        <div>
          <dt>Estimated margin</dt>
          <dd className="mono">{quoteStale || !margin ? "--" : `${groupMoneyString(margin)} USD`}</dd>
        </div>
        <div>
          <dt>Free margin</dt>
          <dd className="mono">
            {account ? `${groupMoneyString(account.free_margin)} ${account.currency}` : "--"}
          </dd>
        </div>
      </dl>
      <button
        type="button"
        className={`btn-submit ${side === "buy" ? "btn-buy" : "btn-sell"}`}
        disabled={!canSubmit}
        onClick={onSubmit}
      >
        {label}
      </button>
      {disabledReason ? <p className="hint disabled-reason">{disabledReason}</p> : null}
      {message ? (
        <p className={`ticket-message ${message.kind === "error" ? "ticket-error" : "ticket-ok"}`} role={message.kind === "error" ? "alert" : undefined}>
          {message.text}
        </p>
      ) : null}
    </section>
  );
}

function PositionsPanel({
  positions,
  onClose,
  activeForMobile,
}: {
  positions: PositionView[];
  onClose: (position: PositionView) => void;
  activeForMobile: boolean;
}) {
  return (
    <section className={`panel area-positions ${activeForMobile ? "panel-active" : ""}`} aria-labelledby="positions-title">
      <div className="panel-head">
        <h2 id="positions-title">Positions</h2>
        <span className="count mono">{positions.length}</span>
      </div>
      {positions.length === 0 ? (
        <p className="empty">No open positions.</p>
      ) : (
        <div className="table-wrap">
          <table className="data-table">
            <thead>
              <tr>
                <th scope="col">Symbol</th>
                <th scope="col">Side</th>
                <th scope="col" className="num">Qty</th>
                <th scope="col" className="num">Entry</th>
                <th scope="col" className="num">Mark</th>
                <th scope="col" className="num">Stop loss</th>
                <th scope="col" className="num">Take profit</th>
                <th scope="col" className="num">Unrealized P/L</th>
                <th scope="col" className="num">Margin</th>
                <th scope="col" className="action-col">Close</th>
              </tr>
            </thead>
            <tbody>
              {positions.map((position) => {
                const pnlClass = position.unrealized_pnl.startsWith("-")
                  ? "neg"
                  : position.unrealized_pnl === "0.00"
                    ? ""
                    : "pos";
                return (
                  <tr key={position.symbol_id}>
                    <td data-label="Symbol" className="strong">{position.symbol}</td>
                    <td data-label="Side">
                      <span className={`side ${position.side === "sell" ? "side-sell-text" : "side-buy-text"}`}>
                        {sideLabel(position.side)}
                      </span>
                    </td>
                    <td data-label="Qty" className="num mono">{position.qty}</td>
                    <td data-label="Entry" className="num mono">{position.entry_price}</td>
                    <td data-label="Mark" className="num mono">{position.mark_price}</td>
                    <td data-label="Stop loss" className="num mono">{position.stop_loss ?? "--"}</td>
                    <td data-label="Take profit" className="num mono">{position.take_profit ?? "--"}</td>
                    <td data-label="Unrealized P/L" className={`num mono ${pnlClass}`}>
                      {formatSignedMoneyString(position.unrealized_pnl)}
                    </td>
                    <td data-label="Margin" className="num mono">{groupMoneyString(position.required_margin)}</td>
                    <td className="action-cell">
                      <button
                        type="button"
                        className="btn-text close-btn"
                        aria-label={`Close ${position.symbol} position`}
                        onClick={() => onClose(position)}
                      >
                        Close
                      </button>
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      )}
    </section>
  );
}

function OrdersPanel({
  orders,
  activeForMobile,
  onModify,
  onCancel,
}: {
  orders: OrderView[];
  activeForMobile: boolean;
  onModify: (order: OrderView) => void;
  onCancel: (order: OrderView) => void;
}) {
  return (
    <section className={`panel area-orders ${activeForMobile ? "panel-active" : ""}`} aria-labelledby="orders-title">
      <div className="panel-head">
        <h2 id="orders-title">Orders</h2>
        <span className="count mono">{orders.length}</span>
      </div>
      {orders.length === 0 ? (
        <p className="empty">No orders yet.</p>
      ) : (
        <div className="table-wrap">
          <table className="data-table">
            <thead>
              <tr>
                <th scope="col">Time</th>
                <th scope="col">Symbol</th>
                <th scope="col">Side</th>
                <th scope="col">Type</th>
                <th scope="col" className="num">Qty</th>
                <th scope="col">Prices</th>
                <th scope="col">TIF / expiry</th>
                <th scope="col">State</th>
                <th scope="col" className="num">Fill / reason</th>
                <th scope="col" className="action-col">Actions</th>
              </tr>
            </thead>
            <tbody>
              {orders.map((order) => {
                const priceParts: string[] = [];
                if (order.stop_price) priceParts.push(`Stop ${order.stop_price}`);
                if (order.limit_price) priceParts.push(`Limit ${order.limit_price}`);
                if (order.sl) priceParts.push(`SL ${order.sl}`);
                if (order.tp) priceParts.push(`TP ${order.tp}`);
                const tifText = `${timeInForceLabel(order.time_in_force)}${
                  order.expires_at_micros ? ` ${formatExpiryMicros(order.expires_at_micros)}` : ""
                }`;
                const fillOrReason =
                  order.reject_code ??
                  order.fill_price ??
                  (order.realized_pnl && order.client_order_id.startsWith("close-")
                    ? `P/L ${formatSignedMoneyString(order.realized_pnl)}`
                    : "--");
                const isPending = order.state === "pending";
                const isActive = order.state === "active";
                const cancellable = isPending || isActive;
                return (
                  <tr key={order.order_id}>
                    <td data-label="Time" className="mono">{formatUpdateTime(order.created_ts_micros)}</td>
                    <td data-label="Symbol" className="strong">{order.symbol}</td>
                    <td data-label="Side">
                      <span className={`side ${order.side === "sell" ? "side-sell-text" : "side-buy-text"}`}>
                        {sideLabel(order.side)}
                      </span>
                    </td>
                    <td data-label="Type">{orderDisplayType(order)}</td>
                    <td data-label="Qty" className="num mono">{order.qty}</td>
                    <td data-label="Prices" className="mono">{priceParts.join(" ") || "--"}</td>
                    <td data-label="TIF / expiry" className="mono">{tifText}</td>
                    <td data-label="State">
                      <span className={`state state-${order.state}`}>{orderStateLabel(order.state)}</span>
                      {order.triggered ? <span className="triggered-tag">Triggered</span> : null}
                    </td>
                    <td data-label="Fill / reason" className="num mono">{fillOrReason}</td>
                    <td className="action-cell">
                      {cancellable ? (
                        <div className="order-actions">
                          {isPending ? (
                            <button
                              type="button"
                              className="btn-text order-action-btn"
                              aria-label={`Modify ${order.symbol} order ${order.order_id}`}
                              onClick={() => onModify(order)}
                            >
                              Modify
                            </button>
                          ) : null}
                          <button
                            type="button"
                            className="btn-text order-action-btn"
                            aria-label={`Cancel ${order.symbol} order ${order.order_id}`}
                            onClick={() => onCancel(order)}
                          >
                            Cancel
                          </button>
                        </div>
                      ) : (
                        <span className="mono">--</span>
                      )}
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      )}
    </section>
  );
}

function ModifyDialog({
  order,
  spec,
  quote,
  busy,
  error,
  onCancel,
  onSave,
}: {
  order: OrderView;
  spec: SymbolView | undefined;
  quote: QuoteView | undefined;
  busy: boolean;
  error: string;
  onCancel: () => void;
  onSave: (changes: ModifyOrderInput) => void;
}) {
  const orderType: OrderTypeValue = order.order_type as OrderTypeValue;
  const [qty, setQty] = useState(order.qty);
  const [limitPrice, setLimitPrice] = useState(order.limit_price ?? "");
  const [stopPrice, setStopPrice] = useState(order.stop_price ?? "");
  const [timeInForce, setTimeInForce] = useState<TimeInForceValue>(
    (order.time_in_force as TimeInForceValue) || "gtc",
  );
  const [expiresAt, setExpiresAt] = useState(toDateTimeLocalValue(order.expires_at_micros));
  const [slPrice, setSlPrice] = useState(order.sl ?? "");
  const [tpPrice, setTpPrice] = useState(order.tp ?? "");
  const [localError, setLocalError] = useState("");
  const qtyRef = useRef<HTMLInputElement | null>(null);
  const dialogRef = useRef<HTMLDivElement | null>(null);
  const previousFocus = useRef<HTMLElement | null>(null);

  useEffect(() => {
    previousFocus.current = document.activeElement instanceof HTMLElement ? document.activeElement : null;
    qtyRef.current?.focus();
    return () => {
      previousFocus.current?.focus();
    };
  }, []);

  useEffect(() => {
    const onKey = (event: KeyboardEvent) => {
      if (event.key === "Escape" && !busy) {
        event.preventDefault();
        onCancel();
      }
      if (event.key === "Tab" && dialogRef.current) {
        const focusables = dialogRef.current.querySelectorAll<HTMLElement>(
          "button:not([disabled]), input:not([disabled]), select:not([disabled])",
        );
        if (focusables.length === 0) return;
        const first = focusables[0];
        const last = focusables[focusables.length - 1];
        if (event.shiftKey && document.activeElement === first) {
          event.preventDefault();
          last.focus();
        } else if (!event.shiftKey && document.activeElement === last) {
          event.preventDefault();
          first.focus();
        }
      }
    };
    document.addEventListener("keydown", onKey);
    return () => document.removeEventListener("keydown", onKey);
  }, [busy, onCancel]);

  const qtyError = spec ? validateQuantity(qty, spec) : "No symbol data.";
  const limitNeeded = usesLimitPrice(orderType);
  const stopNeeded = usesStopPrice(orderType);
  const stopLocked = orderType === "stop_limit" && order.triggered;
  const limitEnabled = limitNeeded && !busy;
  const stopEnabled = stopNeeded && !stopLocked && !busy;
  const limitError = limitEnabled && spec ? validatePrice(limitPrice, spec, true, "limit price") : null;
  const stopError = stopEnabled && spec ? validatePrice(stopPrice, spec, true, "stop price") : null;
  const expiryDisabled = busy || timeInForce !== "gtd";
  const expiryMicros = timeInForce === "gtd" ? parseDateTimeLocalMicros(expiresAt) : null;
  let expiryError: string | null = null;
  if (timeInForce === "gtd" && !expiryDisabled) {
    if (!expiresAt.trim()) expiryError = "Enter a GTD expiry.";
    else if (expiryMicros === null) expiryError = "Enter a valid expiry.";
    else if (expiryMicros <= Date.now() * 1000) expiryError = "Expiry must be in the future.";
  }
  const reference = referencePriceString(
    spec,
    quote,
    order.side === "sell" ? "sell" : "buy",
    orderType,
    limitPrice,
    stopPrice,
  );
  const slError = validateProtectivePrice(
    slPrice,
    spec,
    order.side === "sell" ? "sell" : "buy",
    reference,
    "stop loss",
  );
  const tpError = validateProtectivePrice(
    tpPrice,
    spec,
    order.side === "sell" ? "sell" : "buy",
    reference,
    "take profit",
  );
  const validationError = qtyError ?? limitError ?? stopError ?? slError ?? tpError ?? expiryError;

  const changes: ModifyOrderInput = {};
  if (qty.trim() !== order.qty) changes.qty = qty.trim();
  if (limitEnabled && limitPrice.trim() !== (order.limit_price ?? "")) {
    changes.limit_price = limitPrice.trim();
  }
  if (stopEnabled && stopPrice.trim() !== (order.stop_price ?? "")) {
    changes.stop_price = stopPrice.trim();
  }
  if (timeInForce !== order.time_in_force) changes.time_in_force = timeInForce;
  if (timeInForce === "gtd" && expiryMicros !== null) {
    const initialExpiry = order.expires_at_micros ?? null;
    if (
      changes.time_in_force === "gtd" ||
      initialExpiry === null ||
      Math.floor(expiryMicros / 60_000) !== Math.floor(initialExpiry / 60_000)
    ) {
      changes.expires_at_micros = expiryMicros;
    }
  }
  if (slPrice.trim() !== (order.sl ?? "")) changes.sl = slPrice.trim();
  if (tpPrice.trim() !== (order.tp ?? "")) changes.tp = tpPrice.trim();
  const hasChanges = Object.keys(changes).length > 0;

  const clearLocal = () => {
    if (localError) setLocalError("");
  };

  return (
    <div className="dialog-backdrop">
      <div
        ref={dialogRef}
        className="dialog dialog-modify panel"
        role="dialog"
        aria-modal="true"
        aria-labelledby="modify-dialog-title"
        aria-describedby="modify-dialog-body"
      >
        <h2 id="modify-dialog-title">Modify {order.symbol} order</h2>
        <p id="modify-dialog-body">
          Order {order.order_id} is pending. Changes apply to the resting order.
        </p>
        <form
          onSubmit={(event) => {
            event.preventDefault();
            if (validationError) return;
            if (!hasChanges) {
              setLocalError("Change at least one field to modify the order.");
              return;
            }
            onSave(changes);
          }}
        >
          <div className="dialog-fields">
            <div className="field">
              <label htmlFor="modify-qty">Quantity</label>
              <input
                ref={qtyRef}
                id="modify-qty"
                className="input mono"
                type="text"
                inputMode="decimal"
                autoComplete="off"
                value={qty}
                disabled={busy}
                aria-invalid={qtyError ? true : undefined}
                aria-describedby={qtyError ? "modify-qty-help modify-qty-error" : "modify-qty-help"}
                onChange={(event) => {
                  setQty(event.target.value);
                  clearLocal();
                }}
              />
              <div id="modify-qty-help" className="hint">
                {spec ? `${spec.min_qty} to ${spec.max_qty}, step ${spec.qty_step}` : "--"}
              </div>
              {qtyError ? (
                <div id="modify-qty-error" className="error-text" role="alert">
                  {qtyError}
                </div>
              ) : null}
            </div>
            <div className="field">
              <label htmlFor="modify-limit-price">Limit price</label>
              <input
                id="modify-limit-price"
                className="input mono"
                type="text"
                inputMode="decimal"
                autoComplete="off"
                value={limitPrice}
                disabled={!limitEnabled}
                aria-invalid={limitError ? true : undefined}
                aria-describedby={limitError ? "modify-limit-help modify-limit-error" : "modify-limit-help"}
                onChange={(event) => {
                  setLimitPrice(event.target.value);
                  clearLocal();
                }}
              />
              <div id="modify-limit-help" className="hint">
                {limitNeeded ? "Limit price for this order." : "Disabled for this order type."}
              </div>
              {limitError ? (
                <div id="modify-limit-error" className="error-text" role="alert">
                  {limitError}
                </div>
              ) : null}
            </div>
            <div className="field">
              <label htmlFor="modify-stop-price">Stop price</label>
              <input
                id="modify-stop-price"
                className="input mono"
                type="text"
                inputMode="decimal"
                autoComplete="off"
                value={stopPrice}
                disabled={!stopEnabled}
                aria-invalid={stopError ? true : undefined}
                aria-describedby={stopError ? "modify-stop-help modify-stop-error" : "modify-stop-help"}
                onChange={(event) => {
                  setStopPrice(event.target.value);
                  clearLocal();
                }}
              />
              <div id="modify-stop-help" className="hint">
                {stopLocked
                  ? "Stop price is locked for triggered orders."
                  : stopNeeded
                    ? "Stop price for this order."
                    : "Disabled for this order type."}
              </div>
              {stopError ? (
                <div id="modify-stop-error" className="error-text" role="alert">
                  {stopError}
                </div>
              ) : null}
            </div>
            <div className="field">
              <label htmlFor="modify-sl">Stop loss</label>
              <input
                id="modify-sl"
                className="input mono"
                type="text"
                inputMode="decimal"
                autoComplete="off"
                value={slPrice}
                disabled={busy}
                aria-invalid={slError ? true : undefined}
                aria-describedby={slError ? "modify-sl-help modify-sl-error" : "modify-sl-help"}
                onChange={(event) => {
                  setSlPrice(event.target.value);
                  clearLocal();
                }}
              />
              <div id="modify-sl-help" className="hint">
                Optional. {order.side === "buy" ? "Below reference." : "Above reference."}
              </div>
              {slError ? (
                <div id="modify-sl-error" className="error-text" role="alert">
                  {slError}
                </div>
              ) : null}
            </div>
            <div className="field">
              <label htmlFor="modify-tp">Take profit</label>
              <input
                id="modify-tp"
                className="input mono"
                type="text"
                inputMode="decimal"
                autoComplete="off"
                value={tpPrice}
                disabled={busy}
                aria-invalid={tpError ? true : undefined}
                aria-describedby={tpError ? "modify-tp-help modify-tp-error" : "modify-tp-help"}
                onChange={(event) => {
                  setTpPrice(event.target.value);
                  clearLocal();
                }}
              />
              <div id="modify-tp-help" className="hint">
                Optional. {order.side === "buy" ? "Above reference." : "Below reference."}
              </div>
              {tpError ? (
                <div id="modify-tp-error" className="error-text" role="alert">
                  {tpError}
                </div>
              ) : null}
            </div>
            <div className="field">
              <span className="label" id="modify-tif-label">Time in force</span>
              <div className="segmented tif-toggle" role="group" aria-labelledby="modify-tif-label">
                {(
                  [
                    ["gtc", "GTC"],
                    ["day", "Day"],
                    ["gtd", "GTD"],
                  ] as [TimeInForceValue, string][]
                ).map(([value, text]) => (
                  <button
                    key={value}
                    type="button"
                    className={`seg ${timeInForce === value ? "seg-active" : ""}`}
                    aria-pressed={timeInForce === value}
                    disabled={busy}
                    onClick={() => {
                      setTimeInForce(value);
                      clearLocal();
                    }}
                  >
                    {text}
                  </button>
                ))}
              </div>
            </div>
            <div className="field">
              <label htmlFor="modify-expiry">GTD expiry</label>
              <input
                id="modify-expiry"
                className="input mono"
                type="datetime-local"
                value={expiresAt}
                disabled={expiryDisabled}
                aria-invalid={expiryError ? true : undefined}
                aria-describedby={expiryError ? "modify-expiry-help modify-expiry-error" : "modify-expiry-help"}
                onChange={(event) => {
                  setExpiresAt(event.target.value);
                  clearLocal();
                }}
              />
              <div id="modify-expiry-help" className="hint">
                {timeInForce === "gtd" ? "Local date and time for the order expiry." : "Disabled for GTC and Day."}
              </div>
              {expiryError ? (
                <div id="modify-expiry-error" className="error-text" role="alert">
                  {expiryError}
                </div>
              ) : null}
            </div>
          </div>
          {orderType === "stop_limit" && order.triggered ? (
            <p className="hint">
              Triggered Stop limit orders keep their stop price. Limit price, quantity, time in force and expiry can change.
            </p>
          ) : null}
          {!hasChanges && !validationError ? (
            <p className="hint">Change at least one field to modify the order.</p>
          ) : null}
          {error || localError ? (
            <p className="error-text" role="alert">
              {error || localError}
            </p>
          ) : null}
          <div className="dialog-actions">
            <button type="button" className="btn-secondary" onClick={onCancel} disabled={busy}>
              Cancel
            </button>
            <button
              type="submit"
              className="btn-submit btn-buy dialog-confirm"
              disabled={busy || validationError !== null || !hasChanges}
            >
              {busy ? "Saving changes." : "Save changes"}
            </button>
          </div>
        </form>
      </div>
    </div>
  );
}

function CancelOrderDialog({
  order,
  busy,
  error,
  onCancel,
  onConfirm,
}: {
  order: OrderView;
  busy: boolean;
  error: string;
  onCancel: () => void;
  onConfirm: () => void;
}) {
  const keepRef = useRef<HTMLButtonElement | null>(null);
  const dialogRef = useRef<HTMLDivElement | null>(null);
  const previousFocus = useRef<HTMLElement | null>(null);

  useEffect(() => {
    previousFocus.current = document.activeElement instanceof HTMLElement ? document.activeElement : null;
    keepRef.current?.focus();
    return () => {
      previousFocus.current?.focus();
    };
  }, []);

  useEffect(() => {
    const onKey = (event: KeyboardEvent) => {
      if (event.key === "Escape" && !busy) {
        event.preventDefault();
        onCancel();
      }
      if (event.key === "Tab" && dialogRef.current) {
        const focusables = dialogRef.current.querySelectorAll<HTMLElement>("button:not([disabled])");
        if (focusables.length === 0) return;
        const first = focusables[0];
        const last = focusables[focusables.length - 1];
        if (event.shiftKey && document.activeElement === first) {
          event.preventDefault();
          last.focus();
        } else if (!event.shiftKey && document.activeElement === last) {
          event.preventDefault();
          first.focus();
        }
      }
    };
    document.addEventListener("keydown", onKey);
    return () => document.removeEventListener("keydown", onKey);
  }, [busy, onCancel]);

  return (
    <div className="dialog-backdrop">
      <div
        ref={dialogRef}
        className="dialog panel"
        role="dialog"
        aria-modal="true"
        aria-labelledby="cancel-order-dialog-title"
        aria-describedby="cancel-order-dialog-body"
      >
        <h2 id="cancel-order-dialog-title">Cancel {order.symbol} order?</h2>
        <p id="cancel-order-dialog-body">
          Cancel {order.state === "active" ? "active" : "pending"}{" "}
          {sideLabel(order.side).toLowerCase()} {orderDisplayType(order).toLowerCase()} order{" "}
          {order.order_id} for {order.qty} {order.symbol}? This removes it from the order book.
        </p>
        {error ? (
          <p className="error-text" role="alert">
            {error}
          </p>
        ) : null}
        <div className="dialog-actions">
          <button ref={keepRef} type="button" className="btn-secondary" onClick={onCancel} disabled={busy}>
            Keep order
          </button>
          <button
            type="button"
            className="btn-submit btn-sell dialog-confirm"
            onClick={onConfirm}
            disabled={busy}
          >
            {busy ? "Cancelling order." : "Cancel order"}
          </button>
        </div>
      </div>
    </div>
  );
}

function CloseDialog({
  position,
  spec,
  busy,
  error,
  onCancel,
  onConfirm,
}: {
  position: PositionView;
  spec: SymbolView | undefined;
  busy: boolean;
  error: string;
  onCancel: () => void;
  onConfirm: (qty: string) => void;
}) {
  const [qty, setQty] = useState(position.qty);
  const cancelRef = useRef<HTMLButtonElement | null>(null);
  const dialogRef = useRef<HTMLDivElement | null>(null);
  const previousFocus = useRef<HTMLElement | null>(null);

  useEffect(() => {
    previousFocus.current = document.activeElement instanceof HTMLElement ? document.activeElement : null;
    cancelRef.current?.focus();
    return () => {
      previousFocus.current?.focus();
    };
  }, []);

  useEffect(() => {
    const onKey = (event: KeyboardEvent) => {
      if (event.key === "Escape" && !busy) {
        event.preventDefault();
        onCancel();
      }
      if (event.key === "Tab" && dialogRef.current) {
        const focusables = dialogRef.current.querySelectorAll<HTMLElement>(
          "button:not([disabled]), input:not([disabled])",
        );
        if (focusables.length === 0) return;
        const first = focusables[0];
        const last = focusables[focusables.length - 1];
        if (event.shiftKey && document.activeElement === first) {
          event.preventDefault();
          last.focus();
        } else if (!event.shiftKey && document.activeElement === last) {
          event.preventDefault();
          first.focus();
        }
      }
    };
    document.addEventListener("keydown", onKey);
    return () => document.removeEventListener("keydown", onKey);
  }, [busy, onCancel]);

  const qtyError = (() => {
    if (!spec) return null;
    const raw = qty.trim();
    if (!raw) return "Enter a quantity to close.";
    const base = validateQuantity(raw, spec);
    if (base) return base;
    const entered = parseDecimal(raw, spec.qty_scale);
    const total = parseDecimal(position.qty, spec.qty_scale);
    if (entered === null) return "Enter a valid quantity.";
    if (entered <= 0n) return "Quantity must be greater than zero.";
    if (total !== null && entered > total) return "Quantity cannot exceed the position size.";
    return null;
  })();

  return (
    <div className="dialog-backdrop">
      <div
        ref={dialogRef}
        className="dialog panel"
        role="dialog"
        aria-modal="true"
        aria-labelledby="close-dialog-title"
        aria-describedby="close-dialog-body"
      >
        <h2 id="close-dialog-title">Close {position.symbol}?</h2>
        <p id="close-dialog-body">
          Market close of {qty.trim() || position.qty} lots. Realized P/L is set at fill.
        </p>
        <div className="field">
          <label htmlFor="close-qty">Quantity to close</label>
          <input
            id="close-qty"
            className="input mono"
            type="text"
            inputMode="decimal"
            autoComplete="off"
            value={qty}
            disabled={busy}
            aria-invalid={qtyError ? true : undefined}
            aria-describedby={qtyError ? "close-qty-help close-qty-error" : "close-qty-help"}
            onChange={(event) => setQty(event.target.value)}
          />
          <div id="close-qty-help" className="hint">
            {position.qty} lots open. Enter a smaller quantity for a partial close.
          </div>
          {qtyError ? (
            <div id="close-qty-error" className="error-text" role="alert">
              {qtyError}
            </div>
          ) : null}
        </div>
        {error ? (
          <p className="error-text" role="alert">
            {error}
          </p>
        ) : null}
        <div className="dialog-actions">
          <button ref={cancelRef} type="button" className="btn-secondary" onClick={onCancel} disabled={busy}>
            Cancel
          </button>
          <button
            type="button"
            className="btn-submit btn-sell dialog-confirm"
            onClick={() => onConfirm(qty.trim())}
            disabled={busy || qtyError !== null}
          >
            {busy ? "Closing position." : "Close position"}
          </button>
        </div>
      </div>
    </div>
  );
}

export default function App() {
  const [theme, setTheme] = useState<Theme>(readTheme);
  const [token, setToken] = useState<string | null>(readStoredToken);
  const [accountId, setAccountId] = useState<number | null>(readStoredAccount);
  const [loginBusy, setLoginBusy] = useState(false);
  const [loginMessage, setLoginMessage] = useState("");

  const [symbols, setSymbols] = useState<SymbolView[]>([]);
  const [quotes, setQuotes] = useState<Record<number, QuoteView>>({});
  const [account, setAccount] = useState<AccountView | null>(null);
  const [positions, setPositions] = useState<PositionView[]>([]);
  const [orders, setOrders] = useState<OrderView[]>([]);
  const [challenges, setChallenges] = useState<ChallengeView[]>([]);
  const [selectedSymbol, setSelectedSymbol] = useState("EURUSD");
  const [side, setSide] = useState<"buy" | "sell">("buy");
  const [qty, setQty] = useState("1.00");
  const [qtyTouched, setQtyTouched] = useState(false);
  const [orderType, setOrderType] = useState<OrderTypeValue>("market");
  const [limitPrice, setLimitPrice] = useState("");
  const [stopPrice, setStopPrice] = useState("");
  const [slPrice, setSlPrice] = useState("");
  const [tpPrice, setTpPrice] = useState("");
  const [timeInForce, setTimeInForce] = useState<TimeInForceValue>("gtc");
  const [expiresAt, setExpiresAt] = useState("");
  const [submitting, setSubmitting] = useState(false);
  const [ticketMessage, setTicketMessage] = useState<TicketMessage>(null);
  const [liveMessage, setLiveMessage] = useState("");
  const [loading, setLoading] = useState(false);
  const [connected, setConnected] = useState(true);
  const [pollErrorMessage, setPollErrorMessage] = useState("");
  const [loadError, setLoadError] = useState<{ message: string; code: string; requestId: string } | null>(null);
  const [retryTick, setRetryTick] = useState(0);
  const [lastQuotesAt, setLastQuotesAt] = useState<number | null>(null);
  const [now, setNow] = useState(() => Date.now());
  const [mobileTab, setMobileTab] = useState<MobileTab>("trade");
  const [closeTarget, setCloseTarget] = useState<PositionView | null>(null);
  const [dialogBusy, setDialogBusy] = useState(false);
  const [dialogError, setDialogError] = useState("");
  const [orderAction, setOrderAction] = useState<OrderAction>(null);
  const [orderBusy, setOrderBusy] = useState(false);
  const [orderError, setOrderError] = useState("");

  const loadedRef = useRef(false);
  const pendingKeyRef = useRef<string | null>(null);

  useEffect(() => {
    document.documentElement.dataset.theme = theme;
    try {
      localStorage.setItem(THEME_KEY, theme);
    } catch {
      // Theme still applies for this session.
    }
    const meta = document.querySelector('meta[name="theme-color"]');
    if (meta) meta.setAttribute("content", theme === "dark" ? "#0f1113" : "#f6f6f4");
  }, [theme]);

  useEffect(() => {
    pendingKeyRef.current = null;
  }, [selectedSymbol, side, qty, orderType, limitPrice, stopPrice, slPrice, tpPrice, timeInForce, expiresAt]);

  const loadBundle = useCallback(async () => {
    if (!token || !accountId) return;
    const [nextSymbols, nextQuotes, nextAccount, nextPositions, nextOrders, nextChallenges] =
      await Promise.all([
        fetchSymbols(token),
        fetchQuotes(token),
        fetchAccount(token, accountId),
        fetchPositions(token, accountId),
        fetchOrders(token, accountId),
        fetchChallenges(token, accountId),
      ]);
    const quoteMap: Record<number, QuoteView> = {};
    for (const quote of nextQuotes) quoteMap[quote.symbol_id] = quote;
    setSymbols(nextSymbols);
    setQuotes(quoteMap);
    setAccount(nextAccount);
    setPositions(nextPositions);
    setOrders(nextOrders);
    setChallenges(nextChallenges);
    setLastQuotesAt(Date.now());
    setNow(Date.now());
  }, [token, accountId]);

  const forceSignOut = useCallback(
    (message: string) => {
      const current = token;
      try {
        sessionStorage.removeItem(TOKEN_KEY);
        sessionStorage.removeItem(ACCOUNT_KEY);
      } catch {
        // Ignore storage errors.
      }
      loadedRef.current = false;
      setToken(null);
      setAccountId(null);
      setSymbols([]);
      setQuotes({});
      setAccount(null);
      setPositions([]);
      setOrders([]);
      setChallenges([]);
      setLastQuotesAt(null);
      setConnected(true);
      setPollErrorMessage("");
      setLoadError(null);
      setLoading(false);
      setSubmitting(false);
      setTicketMessage(null);
      setLiveMessage("");
      setCloseTarget(null);
      setDialogBusy(false);
      setDialogError("");
      setOrderAction(null);
      setOrderBusy(false);
      setOrderError("");
      setLoginMessage(message);
      if (current) {
        void logout(current).catch(() => undefined);
      }
    },
    [token],
  );

  useEffect(() => {
    if (!token || !accountId) return;
    let cancelled = false;
    let inFlight = false;
    loadedRef.current = false;
    setLoading(true);
    setLoadError(null);
    setPollErrorMessage("");

    const run = async (initial: boolean) => {
      if (inFlight) return;
      inFlight = true;
      try {
        await loadBundle();
        if (cancelled) return;
        loadedRef.current = true;
        setConnected(true);
        setPollErrorMessage("");
        setLoadError(null);
      } catch (error) {
        if (cancelled) return;
        if (error instanceof ApiError) {
          if (error.code === "AUTH_EXPIRED" || error.code === "AUTH_REQUIRED" || error.code === "AUTH_INVALID") {
            const message =
              error.code === "AUTH_EXPIRED"
                ? "Session expired. Sign in again."
                : error.code === "AUTH_REQUIRED"
                  ? "Sign in to continue."
                  : "Session expired. Sign in again.";
            forceSignOut(message);
            return;
          }
          const message = messageWithCode(error);
          setConnected(false);
          setPollErrorMessage(message);
          if (initial || !loadedRef.current) {
            setLoadError({
              message: error.message,
              code: error.code,
              requestId: error.requestId,
            });
          }
        } else if (error instanceof NetworkError || error instanceof TypeError) {
          setConnected(false);
          setPollErrorMessage("Connection lost. Reconnecting.");
          if (initial || !loadedRef.current) {
            setLoadError({
              message: "Connection lost. Reconnecting.",
              code: "NETWORK",
              requestId: "",
            });
          }
        }
      } finally {
        if (!cancelled) {
          setLoading(false);
          inFlight = false;
        }
      }
    };

    void run(true);
    const poll = window.setInterval(() => {
      void run(false);
    }, 1000);
    const clock = window.setInterval(() => setNow(Date.now()), 1000);
    return () => {
      cancelled = true;
      window.clearInterval(poll);
      window.clearInterval(clock);
    };
  }, [token, accountId, retryTick, loadBundle, forceSignOut]);

  const selectedSpec = useMemo(
    () => symbols.find((symbol) => symbol.symbol === selectedSymbol) ?? symbols[0],
    [symbols, selectedSymbol],
  );
  const selectedQuote = selectedSpec ? quotes[selectedSpec.symbol_id] : undefined;
  const quotesAgeMs = lastQuotesAt === null ? null : Math.max(0, now - lastQuotesAt);
  const serverStale = Boolean(selectedQuote?.stale);
  const stale =
    Boolean(token) &&
    connected &&
    (quotesAgeMs === null || quotesAgeMs > 3000 || serverStale);
  const hideValues = !connected || stale;
  const staleAgeSeconds = Math.max(
    Math.floor((quotesAgeMs ?? 0) / 1000),
    selectedQuote ? Math.floor(Math.max(0, now * 1000 - selectedQuote.last_update_micros) / 1_000_000) : 0,
  );
  const qtyErrorRaw = selectedSpec ? validateQuantity(qty, selectedSpec) : "No symbols available.";
  const qtyError = qtyTouched || qty.trim() !== "" ? qtyErrorRaw : null;

  const handleTheme = (next: Theme) => setTheme(next);

  const handleLogin = async (email: string, password: string) => {
    setLoginBusy(true);
    setLoginMessage("");
    try {
      const response = await login(email, password);
      try {
        sessionStorage.setItem(TOKEN_KEY, response.token);
        sessionStorage.setItem(ACCOUNT_KEY, String(response.account_id));
      } catch {
        // Session storage may be unavailable; in-memory session still works.
      }
      setAccountId(response.account_id);
      setToken(response.token);
      setLastQuotesAt(null);
      setConnected(true);
      setPollErrorMessage("");
      setLoadError(null);
      setLoginMessage("");
    } catch (error) {
      if (error instanceof ApiError) {
        if (error.code === "AUTH_INVALID") {
          setLoginMessage("Login or password is incorrect. Code AUTH_INVALID.");
        } else if (error.code === "ACCOUNT_LOCKED") {
          setLoginMessage("Account locked. Contact support.");
        } else {
          setLoginMessage(messageWithCode(error));
        }
      } else {
        setLoginMessage("Connection lost. Reconnecting.");
      }
    } finally {
      setLoginBusy(false);
    }
  };

  const handleSignOutClick = () => {
    forceSignOut("");
  };

  const selectSymbol = (symbol: string) => {
    setSelectedSymbol(symbol);
    setQtyTouched(false);
    setLimitPrice("");
    setStopPrice("");
    setSlPrice("");
    setTpPrice("");
    setExpiresAt("");
    if (typeof window !== "undefined" && window.matchMedia("(max-width: 640px)").matches) {
      setMobileTab("trade");
    }
  };

  const handleSubmit = async () => {
    setQtyTouched(true);
    const nowMicros = Date.now() * 1000;
    const evaluation = evaluateOrderFields(
      selectedSpec,
      selectedQuote,
      side,
      orderType,
      limitPrice,
      stopPrice,
      timeInForce,
      expiresAt,
      nowMicros,
      slPrice,
      tpPrice,
    );
    const fieldError =
      evaluation.limitError ??
      evaluation.stopError ??
      evaluation.slError ??
      evaluation.tpError ??
      evaluation.expiryError ??
      evaluation.stopsError;
    if (
      !token ||
      !accountId ||
      !selectedSpec ||
      !selectedQuote ||
      submitting ||
      connected !== true ||
      stale ||
      qtyErrorRaw !== null ||
      fieldError !== null
    ) {
      return;
    }
    const input: PlaceOrderInput = {
      symbol: selectedSpec.symbol,
      side,
      qty: qty.trim(),
      order_type: orderType,
      time_in_force: timeInForce,
    };
    if (usesLimitPrice(orderType)) input.limit_price = limitPrice.trim();
    if (usesStopPrice(orderType)) input.stop_price = stopPrice.trim();
    if (slPrice.trim()) input.sl = slPrice.trim();
    if (tpPrice.trim()) input.tp = tpPrice.trim();
    if (timeInForce === "gtd") {
      if (evaluation.expiresMicros === null) return;
      input.expires_at_micros = evaluation.expiresMicros;
    }
    setSubmitting(true);
    setTicketMessage(null);
    const key = pendingKeyRef.current ?? newIdempotencyKey();
    pendingKeyRef.current = key;
    try {
      const result = await placeOrder(token, accountId, input, key);
      pendingKeyRef.current = null;
      const order = result.order;
      const text =
        order.state === "filled"
          ? `Order filled: ${order.qty} ${order.symbol} at ${order.fill_price ?? "--"}.`
          : `Order pending: ${order.qty} ${order.symbol} ${orderTypeLabel(order.order_type)}.`;
      setTicketMessage({ kind: "ok", text });
      setLiveMessage(text);
      await loadBundle();
    } catch (error) {
      if (error instanceof ApiError) {
        if (error.code === "AUTH_EXPIRED" || error.code === "AUTH_REQUIRED" || error.code === "AUTH_INVALID") {
          forceSignOut("Session expired. Sign in again.");
          return;
        }
        let text = messageWithCode(error);
        if (error.code === "NO_MONEY" && account) {
          const price = referencePriceString(
            selectedSpec,
            selectedQuote,
            side,
            orderType,
            limitPrice,
            stopPrice,
          );
          const qtyMinor = parseDecimal(qty, selectedSpec.qty_scale);
          const required =
            price && qtyMinor !== null
              ? estimateMargin(price, selectedSpec.price_scale, qtyMinor, selectedSpec.contract_size, account.leverage)
              : null;
          if (required) {
            text = `Not enough free margin. Required ${groupMoneyString(required)}, available ${groupMoneyString(account.free_margin)}. Code NO_MONEY.`;
          }
        }
        setTicketMessage({ kind: "error", text });
      } else {
        setConnected(false);
        setPollErrorMessage("Connection lost. Reconnecting.");
        setTicketMessage({ kind: "error", text: "Connection lost. Reconnecting." });
      }
    } finally {
      setSubmitting(false);
    }
  };

  const handleModifySave = async (changes: ModifyOrderInput) => {
    if (!orderAction || orderAction.kind !== "modify" || !token || !accountId || orderBusy) return;
    setOrderBusy(true);
    setOrderError("");
    try {
      const result = await modifyOrder(
        token,
        orderAction.order.order_id,
        changes,
        newIdempotencyKey(),
      );
      const order = result.order;
      const priceText = order.fill_price ?? order.limit_price ?? order.stop_price;
      const text =
        order.state === "filled"
          ? `Order filled: ${order.qty} ${order.symbol} at ${order.fill_price ?? "--"}.`
          : priceText
            ? `Order modified: ${order.qty} ${order.symbol} at ${priceText}.`
            : `Order modified: ${order.qty} ${order.symbol}.`;
      setOrderAction(null);
      setTicketMessage({ kind: "ok", text });
      setLiveMessage(text);
      await loadBundle();
    } catch (error) {
      if (error instanceof ApiError) {
        if (error.code === "AUTH_EXPIRED" || error.code === "AUTH_REQUIRED" || error.code === "AUTH_INVALID") {
          forceSignOut("Session expired. Sign in again.");
          return;
        }
        setOrderError(messageWithCode(error));
        if (error.code === "ORDER_NOT_CANCELLABLE" || error.code === "ORDER_NOT_FOUND") {
          await loadBundle().catch(() => undefined);
        }
      } else {
        setConnected(false);
        setPollErrorMessage("Connection lost. Reconnecting.");
        setOrderError("Connection lost. Reconnecting.");
      }
    } finally {
      setOrderBusy(false);
    }
  };

  const handleCancelOrderConfirm = async () => {
    if (!orderAction || orderAction.kind !== "cancel" || !token || !accountId || orderBusy) return;
    setOrderBusy(true);
    setOrderError("");
    try {
      const result = await cancelOrder(
        token,
        orderAction.order.order_id,
        newIdempotencyKey(),
      );
      const order = result.order;
      const label = orderAction.order.state === "active" ? "active" : "pending";
      const text = `Order cancelled: ${label} ${order.symbol} order ${order.order_id}.`;
      setOrderAction(null);
      setTicketMessage({ kind: "ok", text });
      setLiveMessage(text);
      await loadBundle();
    } catch (error) {
      if (error instanceof ApiError) {
        if (error.code === "AUTH_EXPIRED" || error.code === "AUTH_REQUIRED" || error.code === "AUTH_INVALID") {
          forceSignOut("Session expired. Sign in again.");
          return;
        }
        setOrderError(messageWithCode(error));
        if (error.code === "ORDER_NOT_CANCELLABLE" || error.code === "ORDER_NOT_FOUND") {
          await loadBundle().catch(() => undefined);
        }
      } else {
        setConnected(false);
        setPollErrorMessage("Connection lost. Reconnecting.");
        setOrderError("Connection lost. Reconnecting.");
      }
    } finally {
      setOrderBusy(false);
    }
  };

  const handleCloseConfirm = async (closeQty: string) => {
    if (!closeTarget || !token || !accountId || dialogBusy) return;
    setDialogBusy(true);
    setDialogError("");
    try {
      const result = await closePosition(
        token,
        accountId,
        closeTarget.symbol,
        newIdempotencyKey(),
        closeQty,
      );
      const pnl = result.order.realized_pnl ?? "0.00";
      const spec = symbols.find((symbol) => symbol.symbol_id === closeTarget.symbol_id);
      const scale = spec?.qty_scale ?? 2;
      const entered = parseDecimal(closeQty, scale);
      const total = parseDecimal(closeTarget.qty, scale);
      const verb = entered !== null && total !== null && entered < total ? "reduced" : "closed";
      setLiveMessage(`Position ${verb}. Realized P/L ${formatSignedMoneyString(pnl)}.`);
      setCloseTarget(null);
      await loadBundle();
    } catch (error) {
      if (error instanceof ApiError) {
        if (error.code === "AUTH_EXPIRED" || error.code === "AUTH_REQUIRED" || error.code === "AUTH_INVALID") {
          forceSignOut("Session expired. Sign in again.");
          return;
        }
        setDialogError(messageWithCode(error));
        if (error.code === "POSITION_NOT_FOUND") {
          await loadBundle().catch(() => undefined);
        }
      } else {
        setConnected(false);
        setPollErrorMessage("Connection lost. Reconnecting.");
        setDialogError("Connection lost. Reconnecting.");
      }
    } finally {
      setDialogBusy(false);
    }
  };

  if (!token || !accountId) {
    return (
      <LoginScreen
        busy={loginBusy}
        message={loginMessage}
        theme={theme}
        onTheme={handleTheme}
        onLogin={(email, password) => void handleLogin(email, password)}
      />
    );
  }

  return (
    <div className="app">
      <TopBar
        account={account}
        theme={theme}
        onTheme={handleTheme}
        connected={connected}
        onSignOut={handleSignOutClick}
      />
      <div className="banner-wrap">
        <Banner connected={connected} stale={stale} ageSeconds={staleAgeSeconds} />
        {!connected && pollErrorMessage && pollErrorMessage !== "Connection lost. Reconnecting." ? (
          <div className="banner banner-error" role="status">
            {pollErrorMessage}
          </div>
        ) : null}
      </div>

      {loading && !account && !loadError ? (
        <div className="loading-wrap">
          <div className="panel loading-panel" role="status" aria-live="polite">
            <p>Loading account.</p>
            <div className="loading-bar" aria-hidden="true" />
          </div>
        </div>
      ) : null}

      {!account && loadError ? (
        <div className="loading-wrap">
          <div className="panel error-panel" role="alert">
            <h1>Could not load account.</h1>
            <p>{loadError.message} Code {loadError.code}.</p>
            {loadError.requestId ? <p className="mono">Request {loadError.requestId}</p> : null}
            <button type="button" className="btn-secondary" onClick={() => setRetryTick((value) => value + 1)}>
              Retry
            </button>
          </div>
        </div>
      ) : null}

      {account ? (
        <>
          <div className="live-region" role="status" aria-live="polite">
            {liveMessage}
          </div>
          <div className="layout">
            <nav className="mobile-tabs" aria-label="Trading panels">
              {(
                [
                  ["quotes", "Quotes"],
                  ["trade", "Trade"],
                  ["positions", "Positions"],
                  ["orders", "Orders"],
                ] as [MobileTab, string][]
              ).map(([tab, label]) => (
                <button
                  key={tab}
                  type="button"
                  className={`mobile-tab ${mobileTab === tab ? "mobile-tab-active" : ""}`}
                  aria-pressed={mobileTab === tab}
                  onClick={() => setMobileTab(tab)}
                >
                  {label}
                </button>
              ))}
            </nav>

            <AccountSummary account={account} />

            <ChallengePanel
              challenge={challenges.length > 0 ? challenges[challenges.length - 1] : null}
              currency={account.currency}
            />

            <Watchlist
              symbols={symbols}
              quotes={quotes}
              selected={selectedSpec?.symbol ?? selectedSymbol}
              hideValues={hideValues}
              onSelect={selectSymbol}
              activeForMobile={mobileTab === "quotes"}
            />

            <QuoteHeader
              spec={selectedSpec}
              quote={selectedQuote}
              hideValues={hideValues}
              activeForMobile={mobileTab === "trade"}
            />

            <OrderTicket
              spec={selectedSpec}
              quote={selectedQuote}
              account={account}
              side={side}
              qty={qty}
              qtyError={qtyError}
              orderType={orderType}
              limitPrice={limitPrice}
              stopPrice={stopPrice}
              slPrice={slPrice}
              tpPrice={tpPrice}
              timeInForce={timeInForce}
              expiresAt={expiresAt}
              nowMicros={now * 1000}
              quoteStale={stale || !selectedQuote}
              connected={connected}
              submitting={submitting}
              message={ticketMessage}
              onSide={(next) => {
                setSide(next);
                setQtyTouched(false);
              }}
              onQty={(value) => {
                setQty(value);
                setQtyTouched(true);
              }}
              onOrderType={(value) => setOrderType(value)}
              onLimitPrice={(value) => setLimitPrice(value)}
              onStopPrice={(value) => setStopPrice(value)}
              onSlPrice={(value) => setSlPrice(value)}
              onTpPrice={(value) => setTpPrice(value)}
              onTimeInForce={(value) => setTimeInForce(value)}
              onExpiresAt={(value) => setExpiresAt(value)}
              onSubmit={() => void handleSubmit()}
              activeForMobile={mobileTab === "trade"}
            />

            <PositionsPanel
              positions={positions}
              activeForMobile={mobileTab === "positions"}
              onClose={(position) => {
                setDialogError("");
                setCloseTarget(position);
              }}
            />

            <OrdersPanel
              orders={orders}
              activeForMobile={mobileTab === "orders"}
              onModify={(order) => {
                setOrderError("");
                setOrderAction({ kind: "modify", order });
              }}
              onCancel={(order) => {
                setOrderError("");
                setOrderAction({ kind: "cancel", order });
              }}
            />
          </div>
        </>
      ) : null}

      {orderAction?.kind === "modify" ? (
        <ModifyDialog
          key={`modify-${orderAction.order.order_id}`}
          order={orderAction.order}
          spec={symbols.find((symbol) => symbol.symbol_id === orderAction.order.symbol_id)}
          quote={quotes[orderAction.order.symbol_id]}
          busy={orderBusy}
          error={orderError}
          onCancel={() => {
            if (orderBusy) return;
            setOrderAction(null);
            setOrderError("");
          }}
          onSave={(changes) => void handleModifySave(changes)}
        />
      ) : null}

      {orderAction?.kind === "cancel" ? (
        <CancelOrderDialog
          key={`cancel-${orderAction.order.order_id}`}
          order={orderAction.order}
          busy={orderBusy}
          error={orderError}
          onCancel={() => {
            if (orderBusy) return;
            setOrderAction(null);
            setOrderError("");
          }}
          onConfirm={() => void handleCancelOrderConfirm()}
        />
      ) : null}

      {closeTarget ? (
        <CloseDialog
          key={`close-${closeTarget.symbol_id}`}
          position={closeTarget}
          spec={symbols.find((symbol) => symbol.symbol_id === closeTarget.symbol_id)}
          busy={dialogBusy}
          error={dialogError}
          onCancel={() => {
            if (dialogBusy) return;
            setCloseTarget(null);
            setDialogError("");
          }}
          onConfirm={(qty) => void handleCloseConfirm(qty)}
        />
      ) : null}
    </div>
  );
}
