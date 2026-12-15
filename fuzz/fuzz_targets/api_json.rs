use afl::fuzz;
use relia_api::{
    validate_decimal, ClosePositionRequest, DepositRequest, LoginRequest, ModifyOrderRequest,
    PlaceOrderRequest, StartChallengeRequest, WithdrawRequest,
};

fn main() {
    loop {
        fuzz!(|data: &[u8]| {
            let _ = serde_json::from_slice::<serde_json::Value>(data);
            if let Ok(req) = serde_json::from_slice::<LoginRequest>(data) {
                let _ = req.email.len().checked_add(req.password.len());
            }
            if let Ok(req) = serde_json::from_slice::<PlaceOrderRequest>(data) {
                let _ = validate_decimal(&req.qty, 2);
                let _ = req.symbol.len().checked_add(req.side.len());
                if let Some(limit) = req.limit_price.as_deref() {
                    let _ = validate_decimal(limit, 5);
                }
                if let Some(stop) = req.stop_price.as_deref() {
                    let _ = validate_decimal(stop, 5);
                }
                if let Some(tif) = req.time_in_force.as_deref() {
                    let _ = tif.len();
                }
                if let Some(sl) = req.sl.as_deref() {
                    let _ = validate_decimal(sl, 5);
                }
                if let Some(tp) = req.tp.as_deref() {
                    let _ = validate_decimal(tp, 5);
                }
                let _ = req.expires_at_micros;
            }
            if let Ok(req) = serde_json::from_slice::<ModifyOrderRequest>(data) {
                if let Some(qty) = req.qty.as_deref() {
                    let _ = validate_decimal(qty, 2);
                }
                if let Some(limit) = req.limit_price.as_deref() {
                    let _ = validate_decimal(limit, 5);
                }
                if let Some(stop) = req.stop_price.as_deref() {
                    let _ = validate_decimal(stop, 5);
                }
                if let Some(tif) = req.time_in_force.as_deref() {
                    let _ = tif.len();
                }
                if let Some(sl) = req.sl.as_deref() {
                    let _ = validate_decimal(sl, 5);
                }
                if let Some(tp) = req.tp.as_deref() {
                    let _ = validate_decimal(tp, 5);
                }
                let _ = req.expires_at_micros;
            }
            if let Ok(req) = serde_json::from_slice::<ClosePositionRequest>(data) {
                if let Some(qty) = req.qty.as_deref() {
                    let _ = validate_decimal(qty, 2);
                }
            }
            if let Ok(req) = serde_json::from_slice::<DepositRequest>(data) {
                let _ = validate_decimal(&req.amount, 2);
            }
            if let Ok(req) = serde_json::from_slice::<WithdrawRequest>(data) {
                let _ = validate_decimal(&req.amount, 2);
            }
            if let Ok(req) = serde_json::from_slice::<StartChallengeRequest>(data) {
                let rules = req.rules;
                let _ = validate_decimal(&rules.profit_target, 2);
                let _ = validate_decimal(&rules.max_daily_loss, 2);
                let _ = validate_decimal(&rules.max_total_drawdown, 2);
                let _ = rules.min_trading_days.checked_add(1);
            }
        });
    }
}
