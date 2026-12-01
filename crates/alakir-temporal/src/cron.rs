//! Pure, zero-dependency 5-field UTC cron parser and next-tick calculator.
//!
//! Supports standard Temporal schedule expressions (`"0 2 * * *"`, `"30 2 * * *"`,
//! `"0 4 * * MON"`, `"*/15 * * * *"`, `"0 9-17 * * MON-FRI"`, `@hourly`, `@daily`, `@weekly`).

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CronExpr {
    /// Bitmask of valid minutes (bits 0..=59).
    pub minutes: u64,
    /// Bitmask of valid hours (bits 0..=23).
    pub hours: u32,
    /// Bitmask of valid days of month (bits 1..=31).
    pub days_of_month: u32,
    /// Bitmask of valid months (bits 1..=12).
    pub months: u16,
    /// Bitmask of valid days of week (bits 0..=6 where 0 = Sunday, 1 = Monday, ..., 6 = Saturday).
    pub days_of_week: u8,
    pub dom_wildcard: bool,
    pub dow_wildcard: bool,
}

impl CronExpr {
    pub fn parse(expr: &str) -> Result<Self, String> {
        let trimmed = expr.trim();
        let expanded = match trimmed.to_ascii_lowercase().as_str() {
            "@yearly" | "@annually" => "0 0 1 1 *",
            "@monthly" => "0 0 1 * *",
            "@weekly" => "0 0 * * 0",
            "@daily" | "@midnight" => "0 0 * * *",
            "@hourly" => "0 * * * *",
            _ => trimmed,
        };
        let fields: Vec<&str> = expanded.split_whitespace().collect();
        if fields.len() != 5 {
            return Err(format!(
                "cron expression must have 5 fields, got {}: {expr:?}",
                fields.len()
            ));
        }

        let minutes = parse_field(fields[0], 0, 59, false)?;
        let hours = parse_field(fields[1], 0, 23, false)? as u32;
        let dom_wildcard = fields[2] == "*";
        let days_of_month = parse_field(fields[2], 1, 31, false)? as u32;
        let months = parse_field(fields[3], 1, 12, false)? as u16;
        let dow_wildcard = fields[4] == "*";
        let mut dow_raw = parse_field(fields[4], 0, 7, true)?;
        // Normalize Sunday = 7 into bit 0.
        if (dow_raw & (1 << 7)) != 0 {
            dow_raw |= 1;
            dow_raw &= !(1 << 7);
        }
        let days_of_week = dow_raw as u8;

        Ok(Self {
            minutes,
            hours,
            days_of_month,
            months,
            days_of_week,
            dom_wildcard,
            dow_wildcard,
        })
    }

    /// Compute the next UTC timestamp strictly after `after_ms` (in epoch milliseconds).
    /// Returns `None` if no matching date exists within the next 4 years.
    pub fn next_fire_ms(&self, after_ms: u64) -> Option<u64> {
        // Advance to the next whole minute strictly after `after_ms`.
        let next_min_secs = ((after_ms / 1000) / 60 + 1) * 60;
        let (mut year, mut month, mut day, mut hour, mut minute, _) =
            unix_secs_to_utc(next_min_secs as i64);

        let max_year = year + 5;
        while year <= max_year {
            if (self.months & (1u16 << month)) == 0 {
                month += 1;
                if month > 12 {
                    year += 1;
                    month = 1;
                }
                day = 1;
                hour = 0;
                minute = 0;
                continue;
            }

            let dim = days_in_month(year, month);
            if day > dim {
                month += 1;
                if month > 12 {
                    year += 1;
                    month = 1;
                }
                day = 1;
                hour = 0;
                minute = 0;
                continue;
            }

            let dow = day_of_week(year, month, day);
            let dom_match = (self.days_of_month & (1u32 << day)) != 0;
            let dow_match = (self.days_of_week & (1u8 << dow)) != 0;
            // Standard Vixie cron semantics: if both DOM and DOW are restricted, either matches;
            // otherwise both must match.
            let day_ok = if !self.dom_wildcard && !self.dow_wildcard {
                dom_match || dow_match
            } else {
                dom_match && dow_match
            };

            if !day_ok {
                day += 1;
                hour = 0;
                minute = 0;
                continue;
            }

            if (self.hours & (1u32 << hour)) == 0 {
                hour += 1;
                if hour >= 24 {
                    day += 1;
                    hour = 0;
                }
                minute = 0;
                continue;
            }

            if (self.minutes & (1u64 << minute)) == 0 {
                minute += 1;
                if minute >= 60 {
                    hour += 1;
                    if hour >= 24 {
                        day += 1;
                        hour = 0;
                    }
                    minute = 0;
                }
                continue;
            }

            let secs = utc_to_unix_secs(year, month, day, hour, minute, 0);
            return Some((secs as u64).saturating_mul(1000));
        }
        None
    }
}

fn parse_field(field: &str, min: u32, max: u32, is_dow: bool) -> Result<u64, String> {
    let mut mask = 0u64;
    for part in field.split(',') {
        let part = part.trim();
        if part.is_empty() {
            return Err(format!("empty cron component in {field:?}"));
        }
        let (range_str, step) = match part.split_once('/') {
            Some((r, s)) => {
                let step: u32 = s
                    .parse()
                    .map_err(|_| format!("invalid cron step {s:?} in {field:?}"))?;
                if step == 0 {
                    return Err(format!("cron step must be >= 1 in {field:?}"));
                }
                (r, step)
            }
            None => (part, 1),
        };
        let (start, end) = if range_str == "*" {
            (min, if is_dow { 6 } else { max })
        } else if let Some((a, b)) = range_str.split_once('-') {
            (
                parse_atom(a, min, max, is_dow)?,
                parse_atom(b, min, max, is_dow)?,
            )
        } else {
            let v = parse_atom(range_str, min, max, is_dow)?;
            (
                v,
                if part.contains('/') {
                    if is_dow { 6 } else { max }
                } else {
                    v
                },
            )
        };
        if start > end {
            return Err(format!("cron range start > end in {field:?}"));
        }
        let mut cur = start;
        while cur <= end {
            mask |= 1u64 << cur;
            cur = cur.saturating_add(step);
        }
    }
    if mask == 0 {
        return Err(format!("cron field matched nothing: {field:?}"));
    }
    Ok(mask)
}

fn parse_atom(s: &str, min: u32, max: u32, is_dow: bool) -> Result<u32, String> {
    let v = if is_dow {
        match s.to_ascii_uppercase().as_str() {
            "SUN" => 0,
            "MON" => 1,
            "TUE" => 2,
            "WED" => 3,
            "THU" => 4,
            "FRI" => 5,
            "SAT" => 6,
            _ => s
                .parse::<u32>()
                .map_err(|_| format!("invalid cron day-of-week {s:?}"))?,
        }
    } else {
        match s.to_ascii_uppercase().as_str() {
            "JAN" if min == 1 && max == 12 => 1,
            "FEB" if min == 1 && max == 12 => 2,
            "MAR" if min == 1 && max == 12 => 3,
            "APR" if min == 1 && max == 12 => 4,
            "MAY" if min == 1 && max == 12 => 5,
            "JUN" if min == 1 && max == 12 => 6,
            "JUL" if min == 1 && max == 12 => 7,
            "AUG" if min == 1 && max == 12 => 8,
            "SEP" if min == 1 && max == 12 => 9,
            "OCT" if min == 1 && max == 12 => 10,
            "NOV" if min == 1 && max == 12 => 11,
            "DEC" if min == 1 && max == 12 => 12,
            _ => s
                .parse::<u32>()
                .map_err(|_| format!("invalid cron value {s:?}"))?,
        }
    };
    if v < min || v > max {
        return Err(format!("cron value {v} out of range [{min}, {max}]"));
    }
    Ok(v)
}

fn is_leap_year(year: i32) -> bool {
    (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0)
}

fn days_in_month(year: i32, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap_year(year) {
                29
            } else {
                28
            }
        }
        _ => 30,
    }
}

/// Howard Hinnant's civil-from-days algorithm (exact UTC calendar conversion, zero deps).
pub fn unix_secs_to_utc(secs: i64) -> (i32, u32, u32, u32, u32, u32) {
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400) as u32;
    let hour = rem / 3600;
    let minute = (rem % 3600) / 60;
    let second = rem % 60;

    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u32;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = (y + if m <= 2 { 1 } else { 0 }) as i32;
    (year, m, d, hour, minute, second)
}

pub fn utc_to_unix_secs(
    year: i32,
    month: u32,
    day: u32,
    hour: u32,
    minute: u32,
    second: u32,
) -> i64 {
    let y = year as i64 - if month <= 2 { 1 } else { 0 };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let m = month as u64;
    let d = day as u64;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe as i64 - 719_468;
    days * 86_400 + (hour as i64) * 3600 + (minute as i64) * 60 + (second as i64)
}

/// Day of week where 0 = Sunday, 1 = Monday, ..., 6 = Saturday.
/// 1970-01-01 was a Thursday (4).
fn day_of_week(year: i32, month: u32, day: u32) -> u32 {
    let days = utc_to_unix_secs(year, month, day, 0, 0, 0).div_euclid(86_400);
    (days + 4).rem_euclid(7) as u32
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_all_six_cch_go_schedules() {
        // 2026-12-01 is a Tuesday; test at 2026-12-01 01:00:00 UTC.
        let base_ms = (utc_to_unix_secs(2026, 12, 1, 1, 0, 0) as u64) * 1000;

        let cases = [
            ("0 2 * * *", (2026, 12, 1, 2, 0)),
            ("30 2 * * *", (2026, 12, 1, 2, 30)),
            ("0 3 * * *", (2026, 12, 1, 3, 0)),
            ("15 4 * * *", (2026, 12, 1, 4, 15)),
            ("0 17 * * *", (2026, 12, 1, 17, 0)),
            // Next Monday after Tue 2026-12-01 is Mon 2026-12-07.
            ("0 4 * * MON", (2026, 12, 7, 4, 0)),
        ];
        for (expr, expected) in cases {
            let parsed = CronExpr::parse(expr).expect(expr);
            let next = parsed.next_fire_ms(base_ms).expect("next fire");
            let (y, m, d, h, min, s) = unix_secs_to_utc((next / 1000) as i64);
            assert_eq!(
                (y, m, d, h, min, s),
                (
                    expected.0, expected.1, expected.2, expected.3, expected.4, 0
                ),
                "expr={expr}"
            );
        }
    }

    #[test]
    fn leap_year_and_month_rollover() {
        let expr = CronExpr::parse("0 0 29 2 *").unwrap();
        let base_ms = (utc_to_unix_secs(2026, 1, 1, 0, 0, 0) as u64) * 1000;
        let next = expr.next_fire_ms(base_ms).unwrap();
        assert_eq!(
            unix_secs_to_utc((next / 1000) as i64),
            (2028, 2, 29, 0, 0, 0)
        );
    }

    #[test]
    fn step_and_sunday_7_alias() {
        let expr = CronExpr::parse("*/15 * * * 7").unwrap();
        // 2026-12-06 is Sunday.
        let base_ms = (utc_to_unix_secs(2026, 12, 6, 10, 15, 0) as u64) * 1000;
        let next = expr.next_fire_ms(base_ms).unwrap();
        assert_eq!(
            unix_secs_to_utc((next / 1000) as i64),
            (2026, 12, 6, 10, 30, 0)
        );
    }
}
