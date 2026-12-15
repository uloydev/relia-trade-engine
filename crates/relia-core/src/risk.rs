//! Valuation, margin models, and fixed-leverage margin math.

use relia_types::{Money, Price, Qty, TypeError};

fn pow10(exp: u8) -> Option<i128> {
    let mut value: i128 = 1;
    for _ in 0..exp {
        value = value.checked_mul(10)?;
    }
    Some(value)
}

fn divide_half_even(numerator: i128, denominator: i128) -> i128 {
    if numerator == 0 {
        return 0;
    }
    let negative = numerator < 0;
    let magnitude = numerator.unsigned_abs();
    let den = denominator.unsigned_abs();
    let quotient = magnitude / den;
    let remainder = magnitude % den;
    let rounded = if remainder * 2 > den || (remainder * 2 == den && quotient % 2 == 1) {
        quotient + 1
    } else {
        quotient
    };
    let signed = rounded as i128;
    if negative {
        -signed
    } else {
        signed
    }
}

fn rescale_half_even(value: i128, from_scale: u8, to_scale: u8) -> Result<i128, TypeError> {
    if to_scale >= from_scale {
        let factor = pow10(to_scale - from_scale).ok_or(TypeError::Overflow)?;
        value.checked_mul(factor).ok_or(TypeError::Overflow)
    } else {
        let factor = pow10(from_scale - to_scale).ok_or(TypeError::Overflow)?;
        Ok(divide_half_even(value, factor))
    }
}

/// Margin model abstraction from `docs/05-risk-margin.md`.
pub trait MarginModel {
    /// Required margin in account currency for `qty` at `price`.
    fn required_margin(
        &self,
        price: Price,
        qty: Qty,
        contract_size: i64,
        leverage: u32,
        money_scale: u8,
    ) -> Result<Money, TypeError>;
}

/// MVP fixed-leverage margin: notional divided by leverage.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FixedLeverage;

impl MarginModel for FixedLeverage {
    fn required_margin(
        &self,
        price: Price,
        qty: Qty,
        contract_size: i64,
        leverage: u32,
        money_scale: u8,
    ) -> Result<Money, TypeError> {
        if leverage == 0 {
            return Err(TypeError::DivisionByZero);
        }
        let product_scale = price
            .scale()
            .checked_add(qty.scale())
            .ok_or(TypeError::Overflow)?;
        let raw = i128::from(price.minor().unsigned_abs())
            .checked_mul(i128::from(qty.minor().unsigned_abs()))
            .and_then(|v| v.checked_mul(i128::from(contract_size.unsigned_abs())))
            .ok_or(TypeError::Overflow)?;
        let notional = rescale_half_even(raw, product_scale, money_scale)?;
        let margin = divide_half_even(notional, i128::from(leverage));
        Money::try_new(
            i64::try_from(margin).map_err(|_| TypeError::Overflow)?,
            money_scale,
        )
    }
}

/// Unrealized or realized P/L for a signed netting quantity.
///
/// Positive `signed_qty` is long, negative is short. Result is rounded half-even.
pub fn unrealized_pnl(
    entry: Price,
    mark: Price,
    signed_qty: Qty,
    contract_size: i64,
    money_scale: u8,
) -> Result<Money, TypeError> {
    let product_scale = entry
        .scale()
        .checked_add(signed_qty.scale())
        .ok_or(TypeError::Overflow)?;
    let raw = (i128::from(mark.minor()) - i128::from(entry.minor()))
        .checked_mul(i128::from(signed_qty.minor()))
        .and_then(|v| v.checked_mul(i128::from(contract_size)))
        .ok_or(TypeError::Overflow)?;
    let scaled = rescale_half_even(raw, product_scale, money_scale)?;
    Money::try_new(
        i64::try_from(scaled).map_err(|_| TypeError::Overflow)?,
        money_scale,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fixed_leverage_and_pnl_math() {
        let price = Price::parse("1.08433", 5).unwrap();
        let qty = Qty::parse("5.00", 2).unwrap();
        let margin = FixedLeverage
            .required_margin(price, qty, 100_000, 100, 2)
            .unwrap();
        assert_eq!(margin.to_string(), "5421.65");
        assert!(FixedLeverage
            .required_margin(price, Qty::zero(2).unwrap(), 100_000, 0, 2)
            .is_err());

        let entry = Price::parse("1.08433", 5).unwrap();
        let mark = Price::parse("1.08421", 5).unwrap();
        let pnl = unrealized_pnl(entry, mark, qty, 100_000, 2).unwrap();
        assert_eq!(pnl.to_string(), "-60.00");
        let short_qty = Qty::parse("-5.00", 2).unwrap();
        let short_pnl = unrealized_pnl(entry, mark, short_qty, 100_000, 2).unwrap();
        assert_eq!(short_pnl.to_string(), "60.00");
    }
}
