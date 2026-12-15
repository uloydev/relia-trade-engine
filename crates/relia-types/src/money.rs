//! Fixed-point `Price`, `Qty`, and `Money` with explicit scale and checked arithmetic.

use serde::{Deserialize, Serialize};
use std::fmt;

use crate::error::TypeError;

/// Maximum decimal scale supported by fixed-point types.
pub const MAX_SCALE: u8 = 18;

/// Explicit rounding mode for rescaling and multiplication.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Rounding {
    /// Round half to the nearest even minor unit.
    HalfEven,
    /// Round half away from zero.
    HalfUp,
    /// Truncate toward zero.
    TowardZero,
    /// Round any remainder away from zero.
    AwayFromZero,
}

fn validate_scale(scale: u8) -> Result<(), TypeError> {
    if scale > MAX_SCALE {
        Err(TypeError::InvalidScale(scale))
    } else {
        Ok(())
    }
}

fn pow10(exp: u8) -> Option<i128> {
    let mut value: i128 = 1;
    for _ in 0..exp {
        value = value.checked_mul(10)?;
    }
    Some(value)
}

fn divide_rounded(numerator: i128, denominator: i128, rounding: Rounding) -> i128 {
    debug_assert!(denominator > 0);
    if numerator == 0 {
        return 0;
    }
    let negative = numerator < 0;
    let magnitude = numerator.unsigned_abs();
    let den = denominator as u128;
    let quotient = magnitude / den;
    let remainder = magnitude % den;
    let rounded = match rounding {
        Rounding::TowardZero => quotient,
        Rounding::AwayFromZero => quotient + u128::from(remainder > 0),
        Rounding::HalfUp => {
            if remainder * 2 >= den {
                quotient + 1
            } else {
                quotient
            }
        }
        Rounding::HalfEven => {
            let twice = remainder * 2;
            if twice > den || (twice == den && quotient % 2 == 1) {
                quotient + 1
            } else {
                quotient
            }
        }
    };
    let signed = rounded as i128;
    if negative {
        -signed
    } else {
        signed
    }
}

fn rescale_i128(
    value: i128,
    from_scale: u8,
    to_scale: u8,
    rounding: Rounding,
) -> Result<i128, TypeError> {
    validate_scale(from_scale)?;
    validate_scale(to_scale)?;
    if to_scale >= from_scale {
        let factor = pow10(to_scale - from_scale).ok_or(TypeError::Overflow)?;
        value.checked_mul(factor).ok_or(TypeError::Overflow)
    } else {
        let factor = pow10(from_scale - to_scale).ok_or(TypeError::Overflow)?;
        Ok(divide_rounded(value, factor, rounding))
    }
}

fn parse_scaled(input: &str, scale: u8) -> Result<(i64, u8), TypeError> {
    validate_scale(scale)?;
    if input.is_empty() {
        return Err(TypeError::InvalidNumber);
    }
    let (negative, body) = match input.as_bytes()[0] {
        b'-' => (true, &input[1..]),
        b'+' => (false, &input[1..]),
        _ => (false, input),
    };
    if body.is_empty() {
        return Err(TypeError::InvalidNumber);
    }
    let mut parts = body.split('.');
    let whole = parts.next().ok_or(TypeError::InvalidNumber)?;
    let frac_opt = parts.next();
    if parts.next().is_some() {
        return Err(TypeError::InvalidNumber);
    }
    if whole.is_empty() || !whole.bytes().all(|b| b.is_ascii_digit()) {
        return Err(TypeError::InvalidNumber);
    }
    if let Some(frac) = frac_opt {
        if frac.is_empty() || !frac.bytes().all(|b| b.is_ascii_digit()) {
            return Err(TypeError::InvalidNumber);
        }
    }
    let frac = frac_opt.unwrap_or("");
    let scale_usize = usize::from(scale);
    if frac.len() > scale_usize {
        return Err(TypeError::InvalidNumber);
    }

    let mut value: i128 = 0;
    for byte in whole.bytes() {
        value = value
            .checked_mul(10)
            .and_then(|v| v.checked_add(i128::from(byte - b'0')))
            .ok_or(TypeError::Overflow)?;
    }
    for byte in frac.bytes() {
        value = value
            .checked_mul(10)
            .and_then(|v| v.checked_add(i128::from(byte - b'0')))
            .ok_or(TypeError::Overflow)?;
    }
    for _ in frac.len()..scale_usize {
        value = value.checked_mul(10).ok_or(TypeError::Overflow)?;
    }
    if negative {
        value = -value;
    }
    let minor = i64::try_from(value).map_err(|_| TypeError::Overflow)?;
    Ok((minor, scale))
}

macro_rules! fixed_type {
    ($(#[$meta:meta])* $name:ident) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        pub struct $name {
            minor: i64,
            scale: u8,
        }

        impl $name {
            /// Construct from a minor-unit integer and a validated scale.
            pub fn try_new(minor: i64, scale: u8) -> Result<Self, TypeError> {
                validate_scale(scale)?;
                Ok(Self { minor, scale })
            }

            /// Zero with the given scale.
            pub fn zero(scale: u8) -> Result<Self, TypeError> {
                Self::try_new(0, scale)
            }

            /// Parse a decimal string exactly at the given scale.
            ///
            /// More fractional digits than `scale` is rejected rather than rounded.
            pub fn parse(input: &str, scale: u8) -> Result<Self, TypeError> {
                let (minor, scale) = parse_scaled(input, scale)?;
                Ok(Self { minor, scale })
            }

            /// Minor-unit integer.
            pub const fn minor(self) -> i64 {
                self.minor
            }

            /// Decimal scale.
            pub const fn scale(self) -> u8 {
                self.scale
            }

            /// Whether the value is zero.
            pub const fn is_zero(self) -> bool {
                self.minor == 0
            }

            /// Whether the value is negative.
            pub const fn is_negative(self) -> bool {
                self.minor < 0
            }

            /// Whether the value is positive.
            pub const fn is_positive(self) -> bool {
                self.minor > 0
            }

            /// Checked negation.
            pub fn checked_neg(self) -> Result<Self, TypeError> {
                self.minor
                    .checked_neg()
                    .map(|minor| Self {
                        minor,
                        scale: self.scale,
                    })
                    .ok_or(TypeError::Overflow)
            }

            /// Checked absolute value.
            pub fn checked_abs(self) -> Result<Self, TypeError> {
                self.minor
                    .checked_abs()
                    .map(|minor| Self {
                        minor,
                        scale: self.scale,
                    })
                    .ok_or(TypeError::Overflow)
            }

            /// Checked addition; both operands must share the same scale.
            pub fn checked_add(self, rhs: Self) -> Result<Self, TypeError> {
                if self.scale != rhs.scale {
                    return Err(TypeError::ScaleMismatch {
                        left: self.scale,
                        right: rhs.scale,
                    });
                }
                self.minor
                    .checked_add(rhs.minor)
                    .map(|minor| Self {
                        minor,
                        scale: self.scale,
                    })
                    .ok_or(TypeError::Overflow)
            }

            /// Checked subtraction; both operands must share the same scale.
            pub fn checked_sub(self, rhs: Self) -> Result<Self, TypeError> {
                if self.scale != rhs.scale {
                    return Err(TypeError::ScaleMismatch {
                        left: self.scale,
                        right: rhs.scale,
                    });
                }
                self.minor
                    .checked_sub(rhs.minor)
                    .map(|minor| Self {
                        minor,
                        scale: self.scale,
                    })
                    .ok_or(TypeError::Overflow)
            }

            /// Checked multiplication by an integer scalar; scale is unchanged.
            pub fn checked_mul_i64(self, rhs: i64) -> Result<Self, TypeError> {
                self.minor
                    .checked_mul(rhs)
                    .map(|minor| Self {
                        minor,
                        scale: self.scale,
                    })
                    .ok_or(TypeError::Overflow)
            }

            /// Checked division by an integer scalar; truncates toward zero.
            pub fn checked_div_i64(self, rhs: i64) -> Result<Self, TypeError> {
                if rhs == 0 {
                    return Err(TypeError::DivisionByZero);
                }
                self.minor
                    .checked_div(rhs)
                    .map(|minor| Self {
                        minor,
                        scale: self.scale,
                    })
                    .ok_or(TypeError::Overflow)
            }

            /// Convert to another scale using an explicit rounding mode.
            pub fn rescale(self, new_scale: u8, rounding: Rounding) -> Result<Self, TypeError> {
                let value = rescale_i128(i128::from(self.minor), self.scale, new_scale, rounding)?;
                Self::try_new(
                    i64::try_from(value).map_err(|_| TypeError::Overflow)?,
                    new_scale,
                )
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                let negative = self.minor < 0;
                let digits = self.minor.unsigned_abs().to_string();
                let scale = usize::from(self.scale);
                if negative {
                    f.write_str("-")?;
                }
                if scale == 0 {
                    return f.write_str(&digits);
                }
                if digits.len() <= scale {
                    f.write_str("0.")?;
                    for _ in 0..(scale - digits.len()) {
                        f.write_str("0")?;
                    }
                    f.write_str(&digits)
                } else {
                    let split = digits.len() - scale;
                    f.write_str(&digits[..split])?;
                    f.write_str(".")?;
                    f.write_str(&digits[split..])
                }
            }
        }
    };
}

fixed_type!(
    /// Instrument price with its declared decimal scale.
    Price
);
fixed_type!(
    /// Order, position, or volume quantity with its declared decimal scale.
    Qty
);
fixed_type!(
    /// Account currency amount with its declared decimal scale.
    Money
);

fn mul_rescale(
    lhs: (i64, u8),
    rhs: (i64, u8),
    out_scale: u8,
    rounding: Rounding,
) -> Result<i64, TypeError> {
    validate_scale(lhs.1)?;
    validate_scale(rhs.1)?;
    validate_scale(out_scale)?;
    let product_scale = lhs.1.checked_add(rhs.1).ok_or(TypeError::Overflow)?;
    let product = i128::from(lhs.0)
        .checked_mul(i128::from(rhs.0))
        .ok_or(TypeError::Overflow)?;
    let value = rescale_i128(product, product_scale, out_scale, rounding)?;
    i64::try_from(value).map_err(|_| TypeError::Overflow)
}

impl Price {
    /// Multiply this price by a quantity and return money at `out_scale`.
    pub fn checked_mul_qty(
        self,
        qty: Qty,
        out_scale: u8,
        rounding: Rounding,
    ) -> Result<Money, TypeError> {
        let minor = mul_rescale(
            (self.minor, self.scale),
            (qty.minor, qty.scale),
            out_scale,
            rounding,
        )?;
        Money::try_new(minor, out_scale)
    }
}

impl Qty {
    /// Multiply this quantity by a price and return money at `out_scale`.
    pub fn checked_mul_price(
        self,
        price: Price,
        out_scale: u8,
        rounding: Rounding,
    ) -> Result<Money, TypeError> {
        price.checked_mul_qty(self, out_scale, rounding)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_and_format_round_trip() {
        let cases = [
            ("Price", Price::parse("1.08421", 5).unwrap().to_string()),
            ("Qty", Qty::parse("0.10", 2).unwrap().to_string()),
            ("Money", Money::parse("-100000.00", 2).unwrap().to_string()),
            ("Zero", Money::parse("-0.00", 2).unwrap().to_string()),
            ("NoScale", Money::parse("42000", 0).unwrap().to_string()),
            ("Small", Price::parse("0.00001", 5).unwrap().to_string()),
            ("Plus", Qty::parse("+5.00", 2).unwrap().to_string()),
        ];
        assert_eq!(cases[0].1, "1.08421");
        assert_eq!(cases[1].1, "0.10");
        assert_eq!(cases[2].1, "-100000.00");
        assert_eq!(cases[3].1, "0.00");
        assert_eq!(cases[4].1, "42000");
        assert_eq!(cases[5].1, "0.00001");
        assert_eq!(cases[6].1, "5.00");
    }

    #[test]
    fn parse_rejects_invalid_and_overflow() {
        assert_eq!(Price::parse("", 5), Err(TypeError::InvalidNumber));
        assert_eq!(Price::parse("1.", 5), Err(TypeError::InvalidNumber));
        assert_eq!(Price::parse(".5", 5), Err(TypeError::InvalidNumber));
        assert_eq!(Price::parse("1.2.3", 5), Err(TypeError::InvalidNumber));
        assert_eq!(Price::parse("12x", 5), Err(TypeError::InvalidNumber));
        assert_eq!(Price::parse("1.234567", 5), Err(TypeError::InvalidNumber));
        assert_eq!(Price::parse("1.0", 19), Err(TypeError::InvalidScale(19)));
        assert_eq!(
            Price::parse("92233720368547758.08", 2),
            Err(TypeError::Overflow)
        );
    }

    #[test]
    fn scale_mismatch_is_rejected() {
        let money_2 = Money::parse("10.00", 2).unwrap();
        let money_3 = Money::parse("10.000", 3).unwrap();
        assert_eq!(
            money_2.checked_add(money_3),
            Err(TypeError::ScaleMismatch { left: 2, right: 3 })
        );
        assert_eq!(
            money_2.checked_sub(money_3),
            Err(TypeError::ScaleMismatch { left: 2, right: 3 })
        );
    }

    #[test]
    fn overflow_is_rejected() {
        let max = Money::try_new(i64::MAX, 2).unwrap();
        let one = Money::try_new(1, 2).unwrap();
        assert_eq!(max.checked_add(one), Err(TypeError::Overflow));
        let min = Money::try_new(i64::MIN, 2).unwrap();
        assert_eq!(min.checked_neg(), Err(TypeError::Overflow));
        assert_eq!(min.checked_abs(), Err(TypeError::Overflow));
        assert_eq!(
            Money::try_new(5, 2).unwrap().checked_mul_i64(i64::MAX),
            Err(TypeError::Overflow)
        );
        assert_eq!(
            Money::try_new(5, 2).unwrap().checked_div_i64(0),
            Err(TypeError::DivisionByZero)
        );
        assert_eq!(
            Money::try_new(i64::MIN, 2).unwrap().checked_div_i64(-1),
            Err(TypeError::Overflow)
        );
    }

    #[test]
    fn rescale_rounding_modes() {
        let tie_odd = Money::try_new(1235, 2).unwrap(); // 12.35 -> scale 1
        let tie_even = Money::try_new(1225, 2).unwrap(); // 12.25 -> scale 1
        assert_eq!(tie_odd.rescale(1, Rounding::HalfEven).unwrap().minor(), 124);
        assert_eq!(
            tie_even.rescale(1, Rounding::HalfEven).unwrap().minor(),
            122
        );
        assert_eq!(tie_even.rescale(1, Rounding::HalfUp).unwrap().minor(), 123);
        assert_eq!(
            tie_odd.rescale(1, Rounding::TowardZero).unwrap().minor(),
            123
        );
        assert_eq!(
            tie_odd.rescale(1, Rounding::AwayFromZero).unwrap().minor(),
            124
        );
        let negative = Money::try_new(-1235, 2).unwrap();
        assert_eq!(negative.rescale(1, Rounding::HalfUp).unwrap().minor(), -124);
        assert_eq!(
            negative.rescale(1, Rounding::TowardZero).unwrap().minor(),
            -123
        );
        assert_eq!(
            Money::try_new(5, 2)
                .unwrap()
                .rescale(3, Rounding::HalfEven)
                .unwrap()
                .minor(),
            50
        );
        assert_eq!(
            Money::try_new(5, 2)
                .unwrap()
                .rescale(19, Rounding::HalfEven),
            Err(TypeError::InvalidScale(19))
        );
    }

    #[test]
    fn price_times_qty_uses_i128_intermediate_and_rounding() {
        let price = Price::parse("1.25", 2).unwrap();
        let qty = Qty::parse("0.10", 2).unwrap();
        let half_even = price.checked_mul_qty(qty, 2, Rounding::HalfEven).unwrap();
        let half_up = price.checked_mul_qty(qty, 2, Rounding::HalfUp).unwrap();
        assert_eq!(half_even.to_string(), "0.12");
        assert_eq!(half_up.to_string(), "0.13");

        let big = Price::try_new(i64::MAX, 2).unwrap();
        let two = Qty::try_new(2, 0).unwrap();
        assert_eq!(
            big.checked_mul_qty(two, 2, Rounding::HalfEven),
            Err(TypeError::Overflow)
        );
    }
}
