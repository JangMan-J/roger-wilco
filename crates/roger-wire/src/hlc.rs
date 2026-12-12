//! 47+16-bit Hybrid Logical Clock (`protocol.md` §3, `defense-ledger.md` Decision 6).

use crate::wire::MAX_CLOCK_SKEW_MS;
use std::error::Error;
use std::fmt;
use std::io;

pub const HLC_MAX_WALL_MS: i64 = 0x0000_7fff_ffff_ffff;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HlcError {
    InvalidHlc,
    ClockSkew,
}

impl fmt::Display for HlcError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidHlc => write!(f, "invalid negative or out-of-range HLC timestamp"),
            Self::ClockSkew => write!(f, "HLC wall exceeds MAX_CLOCK_SKEW_MS (+300000 ms)"),
        }
    }
}

impl Error for HlcError {}

impl From<HlcError> for io::Error {
    fn from(err: HlcError) -> Self {
        io::Error::new(io::ErrorKind::InvalidData, err.to_string())
    }
}

pub fn hlc_wall_ms(hlc: i64) -> i64 {
    (hlc >> 16) & HLC_MAX_WALL_MS
}

pub fn hlc_counter(hlc: i64) -> u16 {
    (hlc & 0xffff) as u16
}

pub fn pack_hlc(wall_ms: i64, counter: u16) -> Result<i64, HlcError> {
    if !(0..=HLC_MAX_WALL_MS).contains(&wall_ms) {
        return Err(HlcError::InvalidHlc);
    }
    Ok((wall_ms << 16) | i64::from(counter))
}

/// Pure HLC transition (`protocol.md` §3):
/// - `remote == None`: local send event.
/// - `remote == Some(r)`: receive event; rejects `r_wall - now_ms > 300_000` before
///   advancing, with no age cutoff on old timestamps (`defense-ledger.md` Decision 6).
pub fn next_hlc(last: i64, now_ms: i64, remote: Option<i64>) -> Result<i64, HlcError> {
    if last < 0 || !(0..=HLC_MAX_WALL_MS).contains(&now_ms) {
        return Err(HlcError::InvalidHlc);
    }
    if let Some(r) = remote {
        if r < 0 {
            return Err(HlcError::InvalidHlc);
        }
        let r_wall = hlc_wall_ms(r);
        if r_wall - now_ms > MAX_CLOCK_SKEW_MS {
            return Err(HlcError::ClockSkew);
        }
    }

    let prev = match remote {
        Some(r) => last.max(r),
        None => last,
    };
    if now_ms > hlc_wall_ms(prev) {
        return Ok(now_ms << 16);
    }

    let carrying = hlc_counter(prev) == u16::MAX;
    let next = prev.checked_add(1).ok_or(HlcError::ClockSkew)?;
    if carrying && hlc_wall_ms(next) - now_ms > MAX_CLOCK_SKEW_MS {
        return Err(HlcError::ClockSkew);
    }
    Ok(next)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn send_and_recv_transitions_carry_and_skew_bounds() {
        let h0 = pack_hlc(5_000, 0xfffe).unwrap();
        let h1 = next_hlc(h0, 5_000, None).unwrap();
        assert_eq!((hlc_wall_ms(h1), hlc_counter(h1)), (5_000, 0xffff));

        // Carry into 5_001 | 0 within skew bound.
        let h2 = next_hlc(h1, 5_000, None).unwrap();
        assert_eq!((hlc_wall_ms(h2), hlc_counter(h2)), (5_001, 0));

        // Carry across skew ceiling fails without mutating caller state.
        let at_ceiling = pack_hlc(1_000 + MAX_CLOCK_SKEW_MS, 0xffff).unwrap();
        assert_eq!(next_hlc(at_ceiling, 1_000, None), Err(HlcError::ClockSkew));

        // Receive: 8-day-old send is accepted (no 7-day cutoff!).
        let eight_days_ms = 8 * 86_400 * 1_000;
        let old_remote = pack_hlc(10_000, 7).unwrap();
        let now = 10_000 + eight_days_ms;
        let r_ok = next_hlc(h2, now, Some(old_remote)).unwrap();
        assert_eq!((hlc_wall_ms(r_ok), hlc_counter(r_ok)), (now, 0));

        // Receive: tie at wall advances past max counter and carries when max == 0xffff.
        let local = pack_hlc(20_000, 10).unwrap();
        let remote_hi = pack_hlc(20_000, 42).unwrap();
        let tied = next_hlc(local, 19_500, Some(remote_hi)).unwrap();
        assert_eq!((hlc_wall_ms(tied), hlc_counter(tied)), (20_000, 43));

        let remote_max = pack_hlc(20_100, 0xffff).unwrap();
        let carried = next_hlc(tied, 20_000, Some(remote_max)).unwrap();
        assert_eq!((hlc_wall_ms(carried), hlc_counter(carried)), (20_101, 0));

        // Receive: remote > now + 300_000 rejected with ClockSkew.
        let skewed = pack_hlc(20_000 + MAX_CLOCK_SKEW_MS + 1, 0).unwrap();
        assert_eq!(
            next_hlc(carried, 20_000, Some(skewed)),
            Err(HlcError::ClockSkew)
        );
        assert_eq!(
            next_hlc(carried, 20_000, Some(-1)),
            Err(HlcError::InvalidHlc)
        );
    }
}
