//! Five wall-clock fields. Compare real instants when a local minute repeats.
use chrono::{DateTime, Datelike, TimeZone, Utc};
use chrono_tz::Tz;

#[derive(Clone, Debug)]
pub(super) struct Cron {
    fields: [u64; 5],
    either_day: bool,
}

fn field(input: &str, low: u32, high: u32, names: &[&str], name_base: u32) -> Option<u64> {
    let number = |s: &str| {
        let n = if s.bytes().all(|b| b.is_ascii_digit()) {
            s.parse().ok()?
        } else {
            names.iter().position(|name| name.eq_ignore_ascii_case(s))? as u32 + name_base
        };
        (low..=high).contains(&n).then_some(n)
    };
    let mut bits = 0;
    for part in input.split(',') {
        let (range, step) = part.split_once('/').unwrap_or((part, "1"));
        let step = step.parse::<std::num::NonZeroU32>().ok()?.get();
        let (a, b) = if range == "*" {
            (low, high)
        } else if let Some((a, b)) = range.split_once('-') {
            (number(a)?, number(b)?)
        } else {
            let n = number(range)?;
            (n, if part.contains('/') { high } else { n })
        };
        if a > b {
            return None;
        }
        for n in (a..=b).step_by(step as usize) {
            bits |= 1 << n;
        }
    }
    Some(bits)
}

impl Cron {
    pub(super) fn parse(input: &str) -> Option<Self> {
        let words: [&str; 5] = input
            .split_whitespace()
            .collect::<Vec<_>>()
            .try_into()
            .ok()?;
        let months = [
            "jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec",
        ];
        let days = ["sun", "mon", "tue", "wed", "thu", "fri", "sat"];
        let dow = field(words[4], 0, 7, &days, 0)?;
        Some(Self {
            fields: [
                field(words[0], 0, 59, &[], 0)?,
                field(words[1], 0, 23, &[], 0)?,
                field(words[2], 1, 31, &[], 0)?,
                field(words[3], 1, 12, &months, 1)?,
                dow | ((dow >> 7) & 1),
            ],
            either_day: !words[2].starts_with('*') && !words[4].starts_with('*'),
        })
    }

    pub(super) fn next(&self, after: DateTime<Utc>, zone: Tz) -> Option<DateTime<Utc>> {
        let mut date = after.with_timezone(&zone).date_naive();
        let [minutes, hours, dom, months, dow] = self.fields;
        // Eight years cover the longest gap between leap days, across a century.
        for _ in 0..=8 * 366 {
            let day = dom & (1 << date.day()) != 0;
            let weekday = dow & (1 << date.weekday().num_days_from_sunday()) != 0;
            if months & (1 << date.month()) != 0
                && (if self.either_day {
                    day || weekday
                } else {
                    day && weekday
                })
            {
                let mut next = None;
                for h in 0..24 {
                    if hours & (1 << h) == 0 {
                        continue;
                    }
                    for m in 0..60 {
                        if minutes & (1 << m) == 0 {
                            continue;
                        }
                        let local = zone.from_local_datetime(&date.and_hms_opt(h, m, 0)?);
                        for candidate in [local.earliest(), local.latest()].into_iter().flatten() {
                            let t = candidate.with_timezone(&Utc);
                            if t > after && next.is_none_or(|n| t < n) {
                                next = Some(t);
                            }
                        }
                    }
                }
                if next.is_some() {
                    return next;
                }
            }
            date = date.succ_opt()?;
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn next(expr: &str, zone: Tz, after: &str) -> DateTime<Utc> {
        Cron::parse(expr)
            .expect("cron")
            .next(after.parse().expect("instant"), zone)
            .expect("next fire")
    }
    #[test]
    fn five_fields_ranges_steps_names_and_calendar() {
        assert_eq!(
            next("*/15 8-10 13 JAN,MAR MON", Tz::UTC, "2025-01-06T08:14:59Z").to_rfc3339(),
            "2025-01-06T08:15:00+00:00"
        );
        assert_eq!(
            next("0 0 29 2 *", Tz::UTC, "2096-02-29T00:00:00Z").to_rfc3339(),
            "2104-02-29T00:00:00+00:00"
        );
        for s in [
            "",
            "* * * *",
            "0 0 * * * *",
            "60 * * * *",
            "* 24 * * *",
            "0 0 0 * *",
            "*/0 * * * *",
            "2-1 * * * *",
            "0 0 * * 8",
        ] {
            assert!(Cron::parse(s).is_none(), "{s}");
        }
        assert!(
            Cron::parse("0 0 31 2 *")
                .expect("fields")
                .next(Utc::now(), Tz::UTC)
                .is_none()
        );
    }
    #[test]
    fn daylight_saving_gap_and_fold() {
        let zone = chrono_tz::America::New_York;
        assert_eq!(
            next("30 2 * * *", zone, "2025-03-08T07:30:00Z").to_rfc3339(),
            "2025-03-10T06:30:00+00:00"
        );
        assert_eq!(
            next("30 1 * * *", zone, "2025-11-02T05:30:00Z").to_rfc3339(),
            "2025-11-02T06:30:00+00:00"
        );
    }
}
