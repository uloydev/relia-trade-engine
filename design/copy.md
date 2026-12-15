# Copy deck (MVP web trader)

User-facing strings. Sentence case. No em dash, no emoji, no exclamation marks. Every message
states the fact and the next action. Codes come from `docs/27`.

## Product and chrome

| Key | Text |
| --- | --- |
| product | Relia (text wordmark; `[LOGO]` until supplied) |
| account_label | Account |
| demo_badge | Demo |
| theme_light | Light |
| theme_dark | Dark |
| sign_out | Sign out |
| connection_ok | Connected |
| connection_lost | Connection lost. Reconnecting. |
| last_update | Updated {time} |

## Navigation

| Key | Text |
| --- | --- |
| tab_quotes | Quotes |
| tab_trade | Trade |
| tab_positions | Positions |
| tab_orders | Orders |

## Account summary

| Key | Text |
| --- | --- |
| balance | Balance |
| equity | Equity |
| used_margin | Used margin |
| free_margin | Free margin |
| margin_level | Margin level |
| margin_level_none | `--` |

## Challenge summary

| Key | Text |
| --- | --- |
| challenge_title | Challenge |
| challenge_empty | No active challenge. |
| challenge_phase | Phase |
| challenge_phase1 | Phase 1 |
| challenge_phase2 | Phase 2 |
| challenge_funded | Funded |
| challenge_profit_progress | Profit progress |
| challenge_daily_loss_limit | Daily loss limit |
| challenge_max_drawdown | Max drawdown |
| challenge_trading_days | Trading days |
| challenge_violated_rules | Violated rules |
| challenge_reason | Reason |
| challenge_status_active | Active |
| challenge_status_passed | Passed |
| challenge_status_failed | Failed |

## Watchlist and quotes

| Key | Text |
| --- | --- |
| symbol | Symbol |
| bid | Bid |
| ask | Ask |
| spread | Spread |
| change | Change |
| stale_value | `--` |
| stale_banner | Quotes are {age} old. Trading is paused. |
| empty_watchlist | No symbols available. |

## Order ticket

| Key | Text |
| --- | --- |
| order_title | Order ticket |
| side | Side |
| buy | Buy |
| sell | Sell |
| quantity | Quantity |
| quantity_hint | {min} to {max}, step {step} |
| estimated_margin | Estimated margin |
| order_type | Order type |
| order_type_market | Market |
| order_type_limit | Limit |
| order_type_stop | Stop |
| order_type_stop_limit | Stop limit |
| limit_price | Limit price |
| stop_price | Stop price |
| stop_price_disabled | Disabled for limit orders |
| time_in_force | Time in force |
| tif_gtc | GTC |
| tif_day | Day |
| tif_gtd | GTD |
| gtd_expiry | GTD expiry |
| gtd_expiry_disabled | Disabled for GTC and Day |
| reference_price | Reference price |
| stop_loss | Stop loss |
| take_profit | Take profit |
| sl_hint_buy | Optional. Below reference. |
| sl_hint_sell | Optional. Above reference. |
| tp_hint_buy | Optional. Above reference. |
| tp_hint_sell | Optional. Below reference. |
| pending_note | Pending orders reserve no margin until fill. Trigger fills recheck free margin. |
| submit_buy | Buy {qty} {symbol} |
| submit_sell | Sell {qty} {symbol} |
| submitting | Placing order. |
| disabled_stale | Trading paused while quotes are stale. |
| disabled_disconnected | Trading paused while disconnected. |
| invalid_quantity_range | Enter a quantity between {min} and {max}. |
| invalid_quantity_step | Quantity must be a multiple of {step}. |
| invalid_quantity_number | Enter a valid number. |

## Positions

| Key | Text |
| --- | --- |
| positions_title | Positions |
| empty_positions | No open positions. |
| entry | Entry |
| unrealized_pl | Unrealized P/L |
| close_position | Close position |
| close_dialog_title | Close {symbol}? |
| close_dialog_body | Market close of {qty} lots. Realized P/L is set at fill. |
| close_confirm | Close position |
| close_cancel | Cancel |
| closing | Closing position. |
| close_result | Position closed. Realized P/L {pl}. |

## Orders

| Key | Text |
| --- | --- |
| orders_title | Orders |
| empty_orders | No orders yet. |
| time | Time |
| fill_price | Fill price |
| state | State |
| reason | Reason |
| state_filled | Filled |
| state_rejected | Rejected |
| state_cancelled | Cancelled |
| state_expired | Expired |
| state_accepted | Accepted |
| state_partially_filled | Partially filled |
| state_pending | Pending |
| triggered | Triggered |
| modify | Modify |
| cancel | Cancel |
| state_active | Active |
| type_stop_loss | Stop loss |
| type_take_profit | Take profit |
| position_reduced | Position reduced. Realized P/L {pnl}. |
| order_filled | Order filled: {qty} {symbol} at {price}. |
| order_pending | Order pending: {qty} {symbol} {type}. |
| order_modified | Order modified: {qty} {symbol} at {price}. |
| order_cancelled | Order cancelled: pending {symbol} order {order_id}. |

## Modify and cancel pending orders

| Key | Text |
| --- | --- |
| modify_title | Modify {symbol} order |
| modify_body | Order {order_id} is pending. Changes apply to the resting order. |
| modify_stop_rule | Triggered Stop limit orders keep their stop price. Limit price, quantity, time in force and expiry can change. |
| save_changes | Save changes |
| cancel_order_question | Cancel {symbol} order? |
| cancel_order_body | Cancel pending {side} {order_type} order {order_id} for {qty} {symbol}? This removes it from the order book. |
| keep_order | Keep order |
| cancel_order | Cancel order |
| qty_to_close | Quantity to close |
| close_qty_help | {qty} lots open. Enter a smaller quantity for a partial close. |
| cancel_active_body | Cancel active {side} {type} order {order_id} for {qty} {symbol}? This removes it from the order book. |

## Authentication

| Key | Text |
| --- | --- |
| sign_in_title | Sign in |
| login | Login |
| password | Password |
| sign_in | Sign in |
| signing_in | Signing in. |
| auth_invalid | Login or password is incorrect. Code AUTH_INVALID. |
| auth_expired | Session expired. Sign in again. |
| auth_locked | Account locked. Contact support. |
| auth_required | Sign in to continue. |

## Errors

| Code | Text |
| --- | --- |
| NO_MONEY | Not enough free margin. Required {required}, available {free}. |
| MARKET_CLOSED | {symbol} is closed. Trading resumes at {time}. |
| SYMBOL_STALE | Quotes for {symbol} are stale. Try again when they refresh. |
| SYMBOL_FROZEN | Trading in {symbol} is paused. |
| VOLUME_BELOW_MIN | Quantity is below the minimum of {min}. |
| VOLUME_ABOVE_MAX | Quantity is above the maximum of {max}. |
| VOLUME_STEP | Quantity must be a multiple of {step}. |
| RATE_LIMITED | Too many requests. Try again in {seconds}s. |
| DUPLICATE_ORDER_ID | This order was already submitted. |
| ORDER_NOT_FOUND | Order not found. Refresh the list. |
| ORDER_TOO_CLOSE | Price is too close to the current market. Code ORDER_TOO_CLOSE. |
| ORDER_FROZEN | Order is within the freeze level and cannot be changed. Code ORDER_FROZEN. |
| ORDER_NOT_CANCELLABLE | Order is already filled and cannot be cancelled. Code ORDER_NOT_CANCELLABLE. |
| INVALID_ARGUMENT | Check the order fields and try again. Code INVALID_ARGUMENT. |
| invalid_sl_buy | Stop loss must be below reference price. |
| invalid_tp_buy | Take profit must be above reference price. |
| invalid_sl_sell | Stop loss must be above reference price. |
| invalid_tp_sell | Take profit must be below reference price. |
| close_qty_required | Enter a quantity to close. |
| close_qty_exceeds | Quantity cannot exceed the position size. |
| POSITION_NOT_FOUND | Position not found. Refresh the list. |
| INTERNAL | Order rejected. Code INTERNAL. Request id {request_id}. |
| UNAVAILABLE | Service unavailable. Try again. |
| TIMEOUT | Request timed out. Retry with the same order. |
| NETWORK | Connection lost. Reconnecting. |

## Loading and empty

| Key | Text |
| --- | --- |
| loading_account | Loading account. |
| loading_positions | Loading positions. |
| loading_orders | Loading orders. |
| retry | Retry |
| load_failed | Could not load {section}. |

## Rules

- No "Get started", "Learn more", "Explore".
- No promises about speed, uptime, or security.
- No exclamation marks.
- Numbers are formatted per `docs/31` §6, never invented.
