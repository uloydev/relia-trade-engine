export interface SymbolView {
  symbol_id: number;
  symbol: string;
  display_name: string;
  price_scale: number;
  tick_size: string;
  qty_scale: number;
  min_qty: string;
  max_qty: string;
  qty_step: string;
  contract_size: number;
  session_status: string;
  frozen: boolean;
}

export interface QuoteView {
  symbol_id: number;
  symbol: string;
  bid: string;
  ask: string;
  spread: string;
  quote_seq: number;
  source_ts_micros: number;
  last_update_micros: number;
  stale: boolean;
  change_bps: number;
}

export interface AccountView {
  account_id: number;
  currency: string;
  leverage: number;
  status: string;
  balance: string;
  credit: string;
  equity: string;
  floating_pnl: string;
  used_margin: string;
  free_margin: string;
  margin_level_bps: number | null;
  positions_count: number;
}

export interface PositionView {
  symbol_id: number;
  symbol: string;
  side: string;
  qty: string;
  entry_price: string;
  mark_price: string;
  unrealized_pnl: string;
  required_margin: string;
}

export interface OrderView {
  order_id: number;
  client_order_id: string;
  symbol_id: number;
  symbol: string;
  side: string;
  order_type: string;
  qty: string;
  state: string;
  fill_price: string | null;
  deal_id: number | null;
  reject_code: string | null;
  realized_pnl: string | null;
  created_ts_micros: number;
}

export interface OrderResult {
  order: OrderView;
  account: AccountView;
}

export interface LoginResponse {
  token: string;
  expires_at_micros: number;
  account_id: number;
  email: string;
}

export interface ErrorEnvelope {
  code: string;
  message: string;
  request_id: string;
  retryable: boolean;
}

export interface ChallengeView {
  challenge_id: number;
  account_id: number;
  phase: string;
  start_balance: string;
  profit_target: string;
  current_equity: string;
  profit_progress: string;
  max_daily_loss: string;
  max_drawdown: string;
  trading_days: number;
  status: string;
  violated_rules: string[];
  reason: string | null;
}
