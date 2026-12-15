import type { SymbolView } from "./types";

export function parseDecimal(value: string, scale: number): bigint | null {
  const trimmed = value.trim();
  if (!/^[+-]?\d+(\.\d+)?$/.test(trimmed)) return null;
  const negative = trimmed.startsWith("-");
  const body = trimmed.replace(/^[+-]/, "");
  const [whole, frac = ""] = body.split(".");
  if (frac.length > scale) return null;
  const padded = frac.padEnd(scale, "0");
  const digits = `${whole}${padded}`.replace(/^0+(?=\d)/, "");
  const parsed = BigInt(digits || "0");
  return negative ? -parsed : parsed;
}

export function formatMinor(minor: bigint, scale: number): string {
  const negative = minor < 0n;
  const magnitude = negative ? -minor : minor;
  const text = magnitude.toString().padStart(scale + 1, "0");
  if (scale === 0) return `${negative ? "-" : ""}${text}`;
  const split = text.length - scale;
  return `${negative ? "-" : ""}${text.slice(0, split)}.${text.slice(split)}`;
}

export function groupMoneyString(value: string): string {
  const negative = value.startsWith("-");
  const body = negative ? value.slice(1) : value;
  const [whole, frac] = body.split(".");
  const grouped = whole.replace(/\B(?=(\d{3})+(?!\d))/g, ",");
  return `${negative ? "-" : ""}${grouped}${frac !== undefined ? `.${frac}` : ""}`;
}

export function formatSignedMoneyString(value: string): string {
  if (value.startsWith("-")) return groupMoneyString(value);
  const grouped = groupMoneyString(value);
  return grouped.startsWith("+") ? grouped : `+${grouped}`;
}

export function formatPctFromBps(bps: number): string {
  const value = bps / 100;
  const sign = value > 0 ? "+" : "";
  return `${sign}${value.toFixed(2)}%`;
}

export function formatMarginLevel(bps: number | null): string {
  if (bps === null) return "--";
  return `${(bps / 100).toFixed(2)}%`;
}

export function formatUpdateTime(micros: number): string {
  const date = new Date(micros / 1000);
  if (Number.isNaN(date.getTime())) return "--";
  return date.toLocaleTimeString("en-GB", { hour12: false });
}

export function estimateMargin(
  price: string,
  priceScale: number,
  qtyMinor: bigint,
  contractSize: number,
  leverage: number,
): string | null {
  const priceMinor = parseDecimal(price, priceScale);
  if (priceMinor === null || qtyMinor <= 0n || leverage <= 0) return null;
  const denominator = 10n ** BigInt(priceScale) * BigInt(leverage);
  const numerator = priceMinor * qtyMinor * BigInt(contractSize) * 100n;
  const marginMinor = numerator / denominator;
  return formatMinor(marginMinor, 2);
}

export function validateQuantity(qty: string, symbol: SymbolView): string | null {
  const value = parseDecimal(qty, symbol.qty_scale);
  if (value === null) return "Enter a valid number.";
  const min = parseDecimal(symbol.min_qty, symbol.qty_scale);
  const max = parseDecimal(symbol.max_qty, symbol.qty_scale);
  const step = parseDecimal(symbol.qty_step, symbol.qty_scale);
  if (min === null || max === null || step === null) return "Enter a valid number.";
  if (value < min || value > max) {
    return `Enter a quantity between ${symbol.min_qty} and ${symbol.max_qty}.`;
  }
  if (step > 0n && value % step !== 0n) {
    return `Quantity must be a multiple of ${symbol.qty_step}.`;
  }
  return null;
}

export function orderStateLabel(state: string): string {
  const labels: Record<string, string> = {
    accepted: "Accepted",
    partially_filled: "Partially filled",
    filled: "Filled",
    rejected: "Rejected",
    cancelled: "Cancelled",
    expired: "Expired",
    pending: "Pending",
    active: "Active",
  };
  return labels[state] ?? state;
}

export function orderTypeLabel(orderType: string): string {
  const labels: Record<string, string> = {
    market: "Market",
    limit: "Limit",
    stop: "Stop",
    stop_limit: "Stop limit",
  };
  return labels[orderType] ?? orderType;
}

export function timeInForceLabel(timeInForce: string): string {
  const labels: Record<string, string> = {
    gtc: "GTC",
    day: "Day",
    gtd: "GTD",
  };
  return labels[timeInForce] ?? timeInForce;
}

export function formatExpiryMicros(micros: number): string {
  const date = new Date(micros / 1000);
  if (Number.isNaN(date.getTime())) return "--";
  return `${date.toISOString().slice(0, 16).replace("T", " ")} UTC`;
}

export function validatePrice(
  value: string,
  symbol: SymbolView,
  required: boolean,
  label: string,
): string | null {
  const trimmed = value.trim();
  if (!trimmed) return required ? `Enter a ${label.toLowerCase()}.` : null;
  const parsed = parseDecimal(trimmed, symbol.price_scale);
  if (parsed === null) return `Enter a valid ${label.toLowerCase()}.`;
  if (parsed <= 0n) return `${label} must be greater than zero.`;
  const tick = parseDecimal(symbol.tick_size, symbol.price_scale);
  if (tick === null || tick <= 0n || parsed % tick !== 0n) {
    return `${label} must be a multiple of ${symbol.tick_size}.`;
  }
  return null;
}

export function sideLabel(side: string): string {
  return side === "sell" ? "Sell" : "Buy";
}

export function accountStatusLabel(status: string): string {
  const labels: Record<string, string> = {
    active: "Active",
    margincall: "Margin call",
    stopout: "Stop-out",
    suspended: "Suspended",
    closed: "Closed",
  };
  return labels[status.toLowerCase()] ?? status;
}
