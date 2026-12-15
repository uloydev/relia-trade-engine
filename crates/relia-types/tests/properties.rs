use proptest::prelude::*;
use relia_types::{Money, Price, Rounding, TypeError};

fn pow10(exp: u8) -> i128 {
    let mut value = 1i128;
    for _ in 0..exp {
        value *= 10;
    }
    value
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    #[test]
    fn parse_format_round_trip(minor in any::<i64>(), scale in 0u8..=18) {
        let value = Money::try_new(minor, scale).unwrap();
        let parsed = Money::parse(&value.to_string(), scale).unwrap();
        prop_assert_eq!(parsed, value);
        let price = Price::try_new(minor, scale).unwrap();
        prop_assert_eq!(Price::parse(&price.to_string(), scale).unwrap(), price);
    }

    #[test]
    fn too_many_fractional_digits_rejected(scale in 0u8..=18) {
        let text = format!("0.{}1", "0".repeat(usize::from(scale)));
        prop_assert_eq!(Money::parse(&text, scale), Err(TypeError::InvalidNumber));
    }

    #[test]
    fn overflow_returns_error(digits in 20usize..=35, scale in 0u8..=18) {
        let text = "9".repeat(digits);
        prop_assert_eq!(Money::parse(&text, scale), Err(TypeError::Overflow));
        if scale > 0 {
            let too_large = format!("{}.{}", "9".repeat(digits), "9".repeat(usize::from(scale)));
            prop_assert_eq!(Money::parse(&too_large, scale), Err(TypeError::Overflow));
        }
    }

    #[test]
    fn rescale_is_monotonic_and_bounded(
        a in -1_000_000i64..=1_000_000,
        b in -1_000_000i64..=1_000_000,
        from_scale in 0u8..=9,
        to_scale in 0u8..=9,
    ) {
        let (low, high) = if a <= b { (a, b) } else { (b, a) };
        let low_value = Money::try_new(low, from_scale).unwrap();
        let high_value = Money::try_new(high, from_scale).unwrap();
        let modes = [
            Rounding::HalfEven,
            Rounding::HalfUp,
            Rounding::TowardZero,
            Rounding::AwayFromZero,
        ];
        for mode in modes {
            let low_scaled = low_value.rescale(to_scale, mode).unwrap();
            let high_scaled = high_value.rescale(to_scale, mode).unwrap();
            prop_assert!(low_scaled <= high_scaled);
            if to_scale >= from_scale {
                let factor = pow10(to_scale - from_scale);
                prop_assert_eq!(i128::from(low_scaled.minor()), i128::from(low) * factor);
            } else {
                let factor = pow10(from_scale - to_scale);
                let error = (i128::from(low_scaled.minor()) * factor - i128::from(low)).abs();
                prop_assert!(error <= factor);
            }
        }
    }

    #[test]
    fn scale_mismatch_is_rejected(
        a in any::<i64>(),
        b in any::<i64>(),
        scale_a in 0u8..=18,
        scale_b in 0u8..=18,
    ) {
        prop_assume!(scale_a != scale_b);
        let left = Money::try_new(a, scale_a).unwrap();
        let right = Money::try_new(b, scale_b).unwrap();
        prop_assert_eq!(
            left.checked_add(right),
            Err(TypeError::ScaleMismatch { left: scale_a, right: scale_b })
        );
        prop_assert_eq!(
            left.checked_sub(right),
            Err(TypeError::ScaleMismatch { left: scale_a, right: scale_b })
        );
    }
}
