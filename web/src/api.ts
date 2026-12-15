import type {
  AccountView,
  ChallengeView,
  ErrorEnvelope,
  LoginResponse,
  OrderResult,
  OrderView,
  PositionView,
  QuoteView,
  SymbolView,
} from "./types";

export class ApiError extends Error {
  readonly code: string;
  readonly requestId: string;
  readonly status: number;

  constructor(status: number, envelope: ErrorEnvelope) {
    super(envelope.message);
    this.name = "ApiError";
    this.code = envelope.code;
    this.requestId = envelope.request_id;
    this.status = status;
  }
}

export class NetworkError extends Error {
  constructor() {
    super("Connection lost. Reconnecting.");
    this.name = "NetworkError";
  }
}

interface RequestOptions {
  method?: string;
  token?: string | null;
  body?: unknown;
  idempotencyKey?: string;
}

async function request<T>(path: string, options: RequestOptions = {}): Promise<T> {
  const headers: Record<string, string> = { Accept: "application/json" };
  if (options.body !== undefined) headers["Content-Type"] = "application/json";
  if (options.token) headers.Authorization = `Bearer ${options.token}`;
  if (options.idempotencyKey) headers["Idempotency-Key"] = options.idempotencyKey;
  let response: Response;
  try {
    response = await fetch(path, {
      method: options.method ?? "GET",
      headers,
      body: options.body === undefined ? undefined : JSON.stringify(options.body),
      cache: "no-store",
    });
  } catch {
    throw new NetworkError();
  }
  if (!response.ok) {
    let envelope: ErrorEnvelope = {
      code: "INTERNAL",
      message: "Something went wrong. Try again.",
      request_id: "",
      retryable: false,
    };
    try {
      const parsed = (await response.json()) as Partial<ErrorEnvelope>;
      envelope = {
        code: typeof parsed.code === "string" ? parsed.code : envelope.code,
        message: typeof parsed.message === "string" ? parsed.message : envelope.message,
        request_id: typeof parsed.request_id === "string" ? parsed.request_id : "",
        retryable: typeof parsed.retryable === "boolean" ? parsed.retryable : false,
      };
    } catch {
      // Keep fallback envelope.
    }
    throw new ApiError(response.status, envelope);
  }
  if (response.status === 204) return undefined as T;
  return (await response.json()) as T;
}

export function newIdempotencyKey(): string {
  if (typeof crypto !== "undefined" && typeof crypto.randomUUID === "function") {
    return crypto.randomUUID();
  }
  return `key-${Date.now()}-${Math.floor(Math.random() * 1_000_000)}`;
}

export function login(email: string, password: string): Promise<LoginResponse> {
  return request<LoginResponse>("/v1/auth/login", {
    method: "POST",
    body: { email, password },
  });
}

export function logout(token: string): Promise<{ ok: boolean }> {
  return request<{ ok: boolean }>("/v1/auth/logout", { method: "POST", token });
}

export function fetchSymbols(token: string): Promise<SymbolView[]> {
  return request<SymbolView[]>("/v1/symbols", { token });
}

export function fetchQuotes(token: string): Promise<QuoteView[]> {
  return request<QuoteView[]>("/v1/quotes", { token });
}

export function fetchAccount(token: string, accountId: number): Promise<AccountView> {
  return request<AccountView>(`/v1/accounts/${accountId}`, { token });
}

export function fetchPositions(token: string, accountId: number): Promise<PositionView[]> {
  return request<PositionView[]>(`/v1/accounts/${accountId}/positions`, { token });
}

export function fetchOrders(token: string, accountId: number): Promise<OrderView[]> {
  return request<OrderView[]>(`/v1/accounts/${accountId}/orders`, { token });
}

export type OrderType = "market" | "limit" | "stop" | "stop_limit";
export type TimeInForce = "gtc" | "day" | "gtd";

export interface PlaceOrderInput {
  symbol: string;
  side: "buy" | "sell";
  qty: string;
  order_type: OrderType;
  limit_price?: string;
  stop_price?: string;
  time_in_force?: TimeInForce;
  expires_at_micros?: number;
  sl?: string;
  tp?: string;
}

export interface ModifyOrderInput {
  qty?: string;
  limit_price?: string;
  stop_price?: string;
  time_in_force?: TimeInForce;
  expires_at_micros?: number;
  sl?: string;
  tp?: string;
}

export function placeOrder(
  token: string,
  accountId: number,
  input: PlaceOrderInput,
  idempotencyKey: string,
): Promise<OrderResult> {
  void accountId;
  return request<OrderResult>("/v1/orders", {
    method: "POST",
    token,
    idempotencyKey,
    body: input,
  });
}

export function modifyOrder(
  token: string,
  orderId: number,
  input: ModifyOrderInput,
  idempotencyKey: string,
): Promise<OrderResult> {
  return request<OrderResult>(`/v1/orders/${orderId}`, {
    method: "PATCH",
    token,
    idempotencyKey,
    body: input,
  });
}

export function cancelOrder(
  token: string,
  orderId: number,
  idempotencyKey: string,
): Promise<OrderResult> {
  return request<OrderResult>(`/v1/orders/${orderId}`, {
    method: "DELETE",
    token,
    idempotencyKey,
  });
}

export function closePosition(
  token: string,
  accountId: number,
  symbol: string,
  idempotencyKey: string,
  qty?: string,
): Promise<OrderResult> {
  return request<OrderResult>(
    `/v1/accounts/${accountId}/positions/${encodeURIComponent(symbol)}/close`,
    {
      method: "POST",
      token,
      idempotencyKey,
      body: qty ? { qty } : {},
    },
  );
}

export function fetchChallenges(token: string, accountId: number): Promise<ChallengeView[]> {
  return request<ChallengeView[]>(`/v1/accounts/${accountId}/challenges`, { token });
}
