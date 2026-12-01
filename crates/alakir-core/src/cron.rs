/// Zero-dependency 5-field UTC cron parser and due-slot evaluator.
///
/// Format: `<minute> <hour> <day-of-month> <month> <day-of-week>`
/// Supports `*`, `*/step`, `a`, `a-b`, `a-b/step`, comma lists, and aliases
/// (`@hourly`, `@daily`, `@weekly`, `@every_minute`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CronSchedule {
    minutes: u64, // bits 0..=59
    hours: u32,   // bits 0..=23
    doms: u32,    // bits 1..=31
    months: u16,  // bits 1..=12
    dows: u8,     // bits 0..=6 (0 = Sunday)
}

impl CronSchedule {
    pub fn parse(expr: &str) -> Result<Self, String> {
        let normalized = match expr.trim() {
            "@every_minute" => "* * * * *",
            "@hourly" => "0 * * * *",
            "@daily" => "0 0 * * *",
            "@weekly" => "0 0 * * 0",
            other => other,
        };
        let parts: Vec<&str> = normalized.split_whitespace().collect();
        if parts.len() != 5 {
            return Err(format!(
                "cron expression must have 5 fields, got {}: {expr:?}",
                parts.len()
            ));
        }
        let minutes = parse_field(parts[0], 0, 59)?;
        let hours = parse_field(parts[1], 0, 23)? as u32;
        let doms = parse_field(parts[2], 1, 31)? as u32;
        let months = parse_field(parts[3], 1, 12)? as u16;
        // Allow both 0 and 7 for Sunday in standard cron.
        let raw_dow = parse_field(parts[4], 0, 7)?;
        let dows = ((raw_dow & 0x7F) | ((raw_dow >> 7) & 1)) as u8;
        Ok(Self {
            minutes,
            hours,
            doms,
            months,
            dows,
        })
    }

    pub fn matches_minute(&self, epoch_min: u64) -> bool {
        let (month, day, dow, hour, minute) = utc_parts_from_minute(epoch_min);
        (self.minutes & (1u64 << minute)) != 0
            && (self.hours & (1u32 << hour)) != 0
            && (self.doms & (1u32 << day)) != 0
            && (self.months & (1u16 << month)) != 0
            && (self.dows & (1u8 << dow)) != 0
    }

    /// Return the latest matching UTC minute-aligned timestamp (ms) in `[min_slot_ms, now_ms]`,
    /// bounded to a 24-hour catch-up window so newly recovered leaders never replay ancient history.
    pub fn latest_due_slot_ms(&self, now_ms: u64, min_slot_ms: u64) -> Option<u64> {
        let now_min = now_ms / 60_000;
        let floor_min = min_slot_ms
            .div_ceil(60_000)
            .max(now_min.saturating_sub(1440));
        if now_min < floor_min {
            return None;
        }
        let mut m = now_min;
        loop {
            if self.matches_minute(m) {
                return Some(m * 60_000);
            }
            if m == floor_min {
                return None;
            }
            m -= 1;
        }
    }
}

fn parse_field(field: &str, min: u8, max: u8) -> Result<u64, String> {
    let mut mask: u64 = 0;
    for part in field.split(',') {
        let (range_str, step) = match part.split_once('/') {
            Some((r, s)) => {
                let step: u8 = s
                    .parse()
                    .map_err(|_| format!("invalid cron step {s:?} in {field:?}"))?;
                if step == 0 {
                    return Err(format!("cron step cannot be 0 in {field:?}"));
                }
                (r, step)
            }
            None => (part, 1),
        };
        let (start, end) = if range_str == "*" {
            (min, max)
        } else if let Some((a, b)) = range_str.split_once('-') {
            let start: u8 = a
                .parse()
                .map_err(|_| format!("invalid cron start {a:?} in {field:?}"))?;
            let end: u8 = b
                .parse()
                .map_err(|_| format!("invalid cron end {b:?} in {field:?}"))?;
            (start, end)
        } else {
            let v: u8 = range_str
                .parse()
                .map_err(|_| format!("invalid cron value {range_str:?} in {field:?}"))?;
            (v, if part.contains('/') { max } else { v })
        };
        if start < min || end > max || start > end {
            return Err(format!(
                "cron range {start}-{end} out of bounds [{min}..={max}] in {field:?}"
            ));
        }
        let mut cur = start;
        while cur <= end {
            mask |= 1u64 << cur;
            match cur.checked_add(step) {
                Some(n) => cur = n,
                None => break,
            }
        }
    }
    if mask == 0 {
        return Err(format!("empty cron field {field:?}"));
    }
    Ok(mask)
}

/// Convert UTC minutes since 1970-01-01T00:00Z into `(month 1..=12, day 1..=31, dow 0..=6 Sun=0, hour 0..=23, min 0..=59)`.
/// Uses Howard Hinnant's exact civil-from-days algorithm.
fn utc_parts_from_minute(epoch_min: u64) -> (u8, u8, u8, u8, u8) {
    let minute = (epoch_min % 60) as u8;
    let total_hours = epoch_min / 60;
    let hour = (total_hours % 24) as u8;
    let days = (total_hours / 24) as i64;
    // 1970-01-01 was Thursday (4).
    let dow = ((days + 4).rem_euclid(7)) as u8;

    let z = days + 719_468;
    let doe = z.rem_euclid(146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u8;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u8;
    (month, day, dow, hour, minute)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_cron_parsing_and_slots() {
        let sched = CronSchedule::parse("*/5 * * * *").unwrap();
        // 1970-01-01T00:07:30Z -> latest due slot is 00:05:00Z (300_000 ms).
        assert_eq!(
            sched.latest_due_slot_ms(7 * 60_000 + 30_000, 0),
            Some(5 * 60_000)
        );
        // If min_slot_ms is already past 00:05:00Z (e.g. 00:06:00Z), nothing due yet!
        assert_eq!(
            sched.latest_due_slot_ms(7 * 60_000 + 30_000, 6 * 60_000),
            None
        );

        let daily = CronSchedule::parse("@daily").unwrap();
        // 2026-01-15T00:00:00Z
        let ts_min = 20_468u64 * 1440;
        assert!(daily.matches_minute(ts_min));
        assert!(!daily.matches_minute(ts_min + 1));

        assert!(CronSchedule::parse("bad cron").is_err());
        assert!(CronSchedule::parse("*/0 * * * *").is_err());
        assert!(CronSchedule::parse("60 * * * *").is_err());
    }
}
