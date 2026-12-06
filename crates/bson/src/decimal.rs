//! Minimal IEEE-754 Decimal128 (BID) support.
//!
//! Documents are stored and round-tripped byte-for-byte. Numeric conversion is
//! only implemented for the common finite encoding used by drivers for ordinary
//! values; specialized decimal128 arithmetic is deliberately not supported and
//! is documented in `docs/COMPATIBILITY.md`.

use std::fmt;

/// A raw 16-byte BSON Decimal128 value (IEEE-754 decimal128, BID encoding,
/// little-endian on the wire).
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Decimal128([u8; 16]);

const EXPONENT_BIAS: i32 = 6176;
const MAX_COEFFICIENT: u128 = 10u128.pow(34) - 1;

impl Decimal128 {
    pub const fn from_bytes(bytes: [u8; 16]) -> Self {
        Decimal128(bytes)
    }

    /// Encode a (finite) decimal coefficient and base-10 exponent.
    ///
    /// Returns `None` when the coefficient exceeds 10^34 - 1 or the exponent is
    /// outside decimal128's supported range.
    pub fn from_parts(negative: bool, coefficient: u128, exponent: i32) -> Option<Self> {
        if coefficient > MAX_COEFFICIENT {
            return None;
        }
        let biased = exponent.checked_add(EXPONENT_BIAS)?;
        // Biased exponents with the top two bits set are reserved for the
        // special / extended encodings; finite values must stay below 0x3000.
        if !(0..0x3000).contains(&biased) {
            return None;
        }
        // Finite values never set the special exponent prefix (11xxxx).
        let mut bits = coefficient | ((biased as u128) << 113);
        if negative {
            bits |= 1u128 << 127;
        }
        Some(Decimal128(bits.to_le_bytes()))
    }

    pub fn bytes(&self) -> &[u8; 16] {
        &self.0
    }

    pub fn into_bytes(self) -> [u8; 16] {
        self.0
    }

    fn bits(&self) -> u128 {
        u128::from_le_bytes(self.0)
    }

    fn is_special(bits: u128) -> bool {
        ((bits >> 122) & 0x1f) >= 0x1e
    }

    pub fn is_nan(&self) -> bool {
        let bits = self.bits();
        Self::is_special(bits) && ((bits >> 122) & 0x1f) == 0x1f
    }

    pub fn is_infinite(&self) -> bool {
        let bits = self.bits();
        Self::is_special(bits) && ((bits >> 122) & 0x1f) == 0x1e
    }

    pub fn is_finite(&self) -> bool {
        !Self::is_special(self.bits())
    }

    pub fn is_negative(&self) -> bool {
        self.bits() >> 127 == 1
    }

    /// Approximate conversion to `f64` for finite values in the standard BID
    /// layout. Values using the extended exponent encoding return `f64::NAN`.
    pub fn to_f64(&self) -> f64 {
        let bits = self.bits();
        if Self::is_special(bits) {
            return if self.is_nan() {
                f64::NAN
            } else if self.is_negative() {
                f64::NEG_INFINITY
            } else {
                f64::INFINITY
            };
        }
        if (bits >> 125) & 0x3 == 0x3 {
            // Extended-exponent finite encoding is not decoded.
            return f64::NAN;
        }
        let exponent = ((bits >> 113) & 0x3fff) as i32 - EXPONENT_BIAS;
        let coefficient = (bits & ((1u128 << 113) - 1)) as f64;
        let magnitude = coefficient * 10f64.powi(exponent);
        if self.is_negative() {
            -magnitude
        } else {
            magnitude
        }
    }

    /// Approximate conversion to a signed 128-bit integer when the value has no
    /// fractional component.
    pub fn to_i128_exact(&self) -> Option<i128> {
        if !self.is_finite() {
            return None;
        }
        let bits = self.bits();
        if (bits >> 125) & 0x3 == 0x3 {
            return None;
        }
        let exponent = ((bits >> 113) & 0x3fff) as i32 - EXPONENT_BIAS;
        let mut coefficient = (bits & ((1u128 << 113) - 1)) as i128;
        if exponent >= 0 {
            for _ in 0..exponent {
                coefficient = coefficient.checked_mul(10)?;
            }
        } else {
            for _ in 0..(-exponent) {
                if coefficient % 10 != 0 {
                    return None;
                }
                coefficient /= 10;
            }
        }
        Some(if self.is_negative() {
            -coefficient
        } else {
            coefficient
        })
    }
}

impl fmt::Debug for Decimal128 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Decimal128(0x{})", hex_string(&self.0))
    }
}

impl fmt::Display for Decimal128 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let bits = self.bits();
        if self.is_nan() {
            return f.write_str("NaN");
        }
        if self.is_infinite() {
            return f.write_str(if self.is_negative() { "-Infinity" } else { "Infinity" });
        }
        if !self.is_finite() {
            return f.write_str("Decimal128");
        }
        if (bits >> 125) & 0x3 == 0x3 {
            return write!(f, "Decimal128(0x{})", hex_string(&self.0));
        }
        let exponent = ((bits >> 113) & 0x3fff) as i32 - EXPONENT_BIAS;
        let coefficient = bits & ((1u128 << 113) - 1);
        let sign = if self.is_negative() { "-" } else { "" };
        let digits = coefficient.to_string();
        if exponent >= 0 {
            write!(f, "{sign}{digits}E+{exponent}")
        } else {
            write!(f, "{sign}{digits}E{exponent}")
        }
    }
}

fn hex_string(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_and_roundtrips_simple_values() {
        let d = Decimal128::from_parts(false, 12345, -2).unwrap();
        assert!(d.is_finite());
        assert!((d.to_f64() - 123.45).abs() < 1e-9);
        assert_eq!(d.to_i128_exact(), None);
        assert_eq!(Decimal128::from_bytes(d.into_bytes()), d);
    }

    #[test]
    fn negative_values() {
        let d = Decimal128::from_parts(true, 5, 2).unwrap();
        assert!(d.is_negative());
        assert!((d.to_f64() + 500.0).abs() < 1e-9);
    }

    #[test]
    fn rejects_overflow() {
        assert!(Decimal128::from_parts(false, MAX_COEFFICIENT + 1, 0).is_none());
        assert!(Decimal128::from_parts(false, 1, 7000).is_none());
    }
}
