use std::time::{Duration, SystemTime, UNIX_EPOCH};

use super::parse_decimal;

/// Parses an RFC 9110 `Retry-After` field as delay-seconds or IMF-fixdate.
/// Obsolete RFC 850 and asctime date forms are unsupported.
/// Dates before 1970 and leap seconds (`:60`) are rejected.
/// A valid weekday token is required, and its agreement with the date is ignored.
///
/// Valid delays are clamped to `[min, max]`. An elapsed date yields `min`.
/// Invalid values, integer overflow and inverted bounds yield `None`.
#[must_use]
pub fn parse_retry_after(
    raw: &[u8],
    now: SystemTime,
    min: Duration,
    max: Duration,
) -> Option<Duration> {
    if min > max {
        return None;
    }
    let value = std::str::from_utf8(raw).ok()?.trim_matches([' ', '\t']);
    let delay = if value.as_bytes().first()?.is_ascii_digit() {
        Duration::from_secs(parse_decimal(value).ok()?)
    } else {
        parse_http_date(value)?
            .duration_since(now)
            .unwrap_or_default()
    };
    Some(delay.clamp(min, max))
}

fn parse_http_date(value: &str) -> Option<SystemTime> {
    // IMF-fixdate has fixed-width ASCII fields and separators.
    if value.len() != 29
        || !matches!(
            value.get(..3)?,
            "Mon" | "Tue" | "Wed" | "Thu" | "Fri" | "Sat" | "Sun"
        )
        || value.get(3..5)? != ", "
        || value.get(7..8)? != " "
        || value.get(11..12)? != " "
        || value.get(16..17)? != " "
        || value.get(19..20)? != ":"
        || value.get(22..23)? != ":"
        || value.get(25..)? != " GMT"
    {
        return None;
    }

    const MONTHS: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    let day = parse_decimal(value.get(5..7)?).ok()?;
    let month_name = value.get(8..11)?;
    let month_index = MONTHS.iter().position(|&name| name == month_name)?;
    let year = parse_decimal(value.get(12..16)?).ok()?;
    let hour = parse_decimal(value.get(17..19)?).ok()?;
    let minute = parse_decimal(value.get(20..22)?).ok()?;
    let second = parse_decimal(value.get(23..25)?).ok()?;
    if hour > 23 || minute > 59 || second > 59 {
        return None;
    }

    let days = days_from_civil(year, month_index, day)?;
    let seconds = days * 86_400 + hour * 3_600 + minute * 60 + second;
    UNIX_EPOCH.checked_add(Duration::from_secs(seconds))
}

fn days_from_civil(year: u64, month_index: usize, day: u64) -> Option<u64> {
    const EPOCH_YEAR: u64 = 1970;
    // Month starts in a common year, followed by the start of the next year.
    const MONTH_STARTS: [u64; 13] = [0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334, 365];

    let years_since_epoch = year.checked_sub(EPOCH_YEAR)?;
    let leap_days = leap_days_before(year);
    let leap_day = leap_days_before(year + 1) - leap_days;
    let &[month_start, next_month_start] = MONTH_STARTS.get(month_index..)?.first_chunk()?;
    let days_in_month =
        next_month_start - month_start + if month_index == 1 { leap_day } else { 0 };
    if day == 0 || day > days_in_month {
        return None;
    }

    let days_before_year = years_since_epoch * 365 + leap_days - leap_days_before(EPOCH_YEAR);
    let days_before_month = month_start + if month_index > 1 { leap_day } else { 0 };
    Some(days_before_year + days_before_month + day - 1)
}

const fn leap_days_before(year: u64) -> u64 {
    let previous_year = year - 1;
    previous_year / 4 - previous_year / 100 + previous_year / 400
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    const MIN: Duration = Duration::from_secs(1);
    const MAX: Duration = Duration::from_secs(3600);
    const NOW: SystemTime = UNIX_EPOCH;

    #[test]
    fn parses_and_clamps_delay_seconds() {
        for (raw, expected) in [
            (b" \t0042\t ".as_slice(), Duration::from_secs(42)),
            (b"0", MIN),
            (b"3601", MAX),
            (b"18446744073709551615", MAX),
        ] {
            assert_eq!(parse_retry_after(raw, NOW, MIN, MAX), Some(expected));
        }
    }

    #[test]
    fn parses_and_clamps_imf_fixdate_relative_to_now() {
        let now = NOW + Duration::from_millis(1250);
        for (raw, expected) in [
            (
                b"Thu, 01 Jan 1970 00:00:43 GMT",
                Duration::from_millis(41750),
            ),
            (b"Thu, 01 Jan 1970 00:00:00 GMT", MIN),
            (b"Fri, 02 Jan 1970 00:00:00 GMT", MAX),
        ] {
            assert_eq!(parse_retry_after(raw, now, MIN, MAX), Some(expected));
        }
    }

    #[test]
    fn converts_calendar_boundaries_to_unix_seconds() {
        for (raw, seconds) in [
            (b"Thu, 01 Jan 1970 00:00:00 GMT", 0),
            (b"Thu, 31 Dec 1970 23:59:59 GMT", 31_535_999),
            (b"Fri, 01 Jan 1971 00:00:00 GMT", 31_536_000),
            (b"Tue, 29 Feb 2000 00:00:00 GMT", 951_782_400),
            (b"Thu, 29 Feb 2024 00:00:00 GMT", 1_709_164_800),
            (b"Fri, 01 Mar 2024 00:00:00 GMT", 1_709_251_200),
            (b"Mon, 01 Mar 2100 00:00:00 GMT", 4_107_542_400),
            (b"Fri, 31 Dec 9999 23:59:59 GMT", 253_402_300_799),
        ] {
            assert_eq!(
                parse_retry_after(raw, NOW, Duration::ZERO, Duration::MAX),
                Some(Duration::from_secs(seconds)),
                "{raw:?}",
            );
        }
    }

    #[test]
    fn accepts_a_valid_but_mismatched_weekday() {
        let expected = Some(Duration::from_secs(784_111_777));
        for raw in [
            b"Sun, 06 Nov 1994 08:49:37 GMT".as_slice(),
            b"\t Mon, 06 Nov 1994 08:49:37 GMT \t",
        ] {
            assert_eq!(parse_retry_after(raw, NOW, MIN, Duration::MAX), expected);
        }
    }

    #[test]
    fn rejects_malformed_internal_spacing() {
        for raw in [
            b"Sun,06 Nov 1994 08:49:37 GMT".as_slice(),
            b"Sun,  06 Nov 1994 08:49:37 GMT",
            b"Sun,  6 Nov 1994 08:49:37 GMT",
            b"Sun, 06\tNov 1994 08:49:37 GMT",
            b"Sun, 06 Nov\t1994 08:49:37 GMT",
            b"Sun, 06 Nov 1994\t08:49:37 GMT",
            b"Sun, 06 Nov 1994 08:49:37\tGMT",
        ] {
            assert_eq!(parse_retry_after(raw, NOW, MIN, MAX), None, "{raw:?}");
        }
    }

    #[test]
    fn rejects_invalid_and_obsolete_values() {
        for raw in [
            b"".as_slice(),
            b"-1",
            b"+1",
            b"garbage",
            b"1.5",
            b"1, 2",
            b"18446744073709551616",
            b"\xff",
            b"Wed, 31 Dec 1969 23:59:59 GMT",
            b"Fri, 01 Jan 10000 00:00:00 GMT",
            b"Sat, 31 Dec 2016 23:59:60 GMT",
            b"Wed, 29 Feb 2023 00:00:00 GMT",
            b"Sun, 29 Feb 2100 00:00:00 GMT",
            b"Sun, 31 Feb 1994 08:49:37 GMT",
            b"Sun, 00 Nov 1994 08:49:37 GMT",
            b"Nop, 06 Nov 1994 08:49:37 GMT",
            b"sun, 06 Nov 1994 08:49:37 GMT",
            b"Sun, 06 nov 1994 08:49:37 GMT",
            b"Sun, 06 Nov +994 08:49:37 GMT",
            b"Sun, 06 Nov 1994 24:49:37 GMT",
            b"Sun, 06 Nov 1994 08:60:37 GMT",
            b"Sun, 06 Nov 1994 08-49:37 GMT",
            b"Sun, 06 Nov 1994 08:49:37 UTC",
            b"Sunday, 06-Nov-94 08:49:37 GMT",
            b"Sun Nov  6 08:49:37 1994",
        ] {
            assert_eq!(parse_retry_after(raw, NOW, MIN, MAX), None, "{raw:?}");
        }
        assert_eq!(parse_retry_after(b"1", NOW, MAX, MIN), None);
    }

    proptest! {
        #[test]
        fn arbitrary_field_values_cannot_escape_bounds(raw in prop::collection::vec(any::<u8>(), 0..512)) {
            if let Some(delay) = parse_retry_after(&raw, NOW, MIN, MAX) {
                prop_assert!((MIN..=MAX).contains(&delay));
            }
        }
    }
}
