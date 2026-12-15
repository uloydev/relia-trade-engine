//! Pure deterministic trading calendar with IANA timezones, DST handling, holidays,
//! early closes, breaks, and overnight/weekend sessions.

use std::collections::BTreeMap;

use chrono::{
    Datelike, Duration, LocalResult, NaiveDate, NaiveTime, TimeZone, Utc, Weekday as ChronoWeekday,
};
use chrono_tz::Tz;
use relia_types::Timestamp;
use serde::{Deserialize, Serialize};

const SECONDS_PER_DAY: i64 = 86_400;
const SECONDS_PER_WEEK: i64 = 604_800;
const MAX_DST_GAP_PROBE_SECONDS: i64 = 6 * 3_600;
const NEXT_SEARCH_DAYS: i64 = 370;

/// Calendar validation or local-time resolution error.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CalendarError {
    #[error("invalid IANA timezone: {0}")]
    InvalidTimezone(String),
    #[error("invalid date key: {0}")]
    InvalidDate(String),
    #[error("invalid local time")]
    InvalidTime,
    #[error("zero-length or reversed session window")]
    ZeroLengthWindow,
    #[error("overlapping session windows")]
    OverlappingWindows,
    #[error("local time cannot be resolved in timezone")]
    UnresolvedLocalTime,
}

/// Weekday for weekly session windows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Weekday {
    Monday,
    Tuesday,
    Wednesday,
    Thursday,
    Friday,
    Saturday,
    Sunday,
}

impl Weekday {
    fn from_chrono(day: ChronoWeekday) -> Self {
        match day {
            ChronoWeekday::Mon => Self::Monday,
            ChronoWeekday::Tue => Self::Tuesday,
            ChronoWeekday::Wed => Self::Wednesday,
            ChronoWeekday::Thu => Self::Thursday,
            ChronoWeekday::Fri => Self::Friday,
            ChronoWeekday::Sat => Self::Saturday,
            ChronoWeekday::Sun => Self::Sunday,
        }
    }

    const fn index(self) -> i64 {
        match self {
            Self::Monday => 0,
            Self::Tuesday => 1,
            Self::Wednesday => 2,
            Self::Thursday => 3,
            Self::Friday => 4,
            Self::Saturday => 5,
            Self::Sunday => 6,
        }
    }
}

/// Local wall-clock time at second precision.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct LocalTime {
    pub hour: u8,
    pub minute: u8,
    pub second: u8,
}

impl LocalTime {
    /// Construct and validate a local time.
    pub fn new(hour: u8, minute: u8, second: u8) -> Result<Self, CalendarError> {
        let value = Self {
            hour,
            minute,
            second,
        };
        value.validate()?;
        Ok(value)
    }

    /// Validate hour/minute/second ranges.
    pub fn validate(self) -> Result<(), CalendarError> {
        if self.hour > 23 || self.minute > 59 || self.second > 59 {
            Err(CalendarError::InvalidTime)
        } else {
            Ok(())
        }
    }

    const fn seconds_of_day(self) -> i64 {
        self.hour as i64 * 3_600 + self.minute as i64 * 60 + self.second as i64
    }

    fn to_naive_time(self) -> NaiveTime {
        NaiveTime::from_hms_opt(
            u32::from(self.hour),
            u32::from(self.minute),
            u32::from(self.second),
        )
        .unwrap_or_else(|| NaiveTime::from_hms_opt(0, 0, 0).expect("00:00:00 is valid"))
    }
}

/// Weekly recurring session window. Close may be on the same day or a later weekday, so
/// overnight and weekend-wrap sessions are expressed directly.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WeeklySessionWindow {
    pub open_day: Weekday,
    pub open: LocalTime,
    pub close_day: Weekday,
    pub close: LocalTime,
}

/// Session window on one local date (holiday = empty list, early close = custom window).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LocalSessionWindow {
    pub open: LocalTime,
    pub close: LocalTime,
}

/// Full per-symbol trading calendar.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TradingCalendar {
    pub timezone: String,
    pub weekly_sessions: Vec<WeeklySessionWindow>,
    pub date_overrides: BTreeMap<String, Vec<LocalSessionWindow>>,
    pub gtc_max_age_days: Option<u32>,
}

impl Default for TradingCalendar {
    fn default() -> Self {
        Self::closed_utc()
    }
}

impl TradingCalendar {
    /// Construct and validate a trading calendar.
    pub fn new(
        timezone: impl Into<String>,
        weekly_sessions: Vec<WeeklySessionWindow>,
        date_overrides: BTreeMap<String, Vec<LocalSessionWindow>>,
        gtc_max_age_days: Option<u32>,
    ) -> Result<Self, CalendarError> {
        let calendar = Self {
            timezone: timezone.into(),
            weekly_sessions,
            date_overrides,
            gtc_max_age_days,
        };
        calendar.validate()?;
        Ok(calendar)
    }

    /// 24/7 daily sessions in UTC, each ending at the next local midnight.
    pub fn daily_utc_247() -> Self {
        let midnight = LocalTime {
            hour: 0,
            minute: 0,
            second: 0,
        };
        let days = [
            Weekday::Monday,
            Weekday::Tuesday,
            Weekday::Wednesday,
            Weekday::Thursday,
            Weekday::Friday,
            Weekday::Saturday,
            Weekday::Sunday,
        ];
        let weekly_sessions = days
            .into_iter()
            .enumerate()
            .map(|(index, open_day)| WeeklySessionWindow {
                open_day,
                open: midnight,
                close_day: days[(index + 1) % days.len()],
                close: midnight,
            })
            .collect();
        Self {
            timezone: "UTC".into(),
            weekly_sessions,
            date_overrides: BTreeMap::new(),
            gtc_max_age_days: None,
        }
    }

    /// Always-closed calendar in UTC (legacy `trading_open = false` upcast).
    pub fn closed_utc() -> Self {
        Self {
            timezone: "UTC".into(),
            weekly_sessions: Vec::new(),
            date_overrides: BTreeMap::new(),
            gtc_max_age_days: None,
        }
    }

    /// Parse and validate the configured IANA timezone.
    pub fn parsed_timezone(&self) -> Result<Tz, CalendarError> {
        self.timezone
            .parse::<Tz>()
            .map_err(|_| CalendarError::InvalidTimezone(self.timezone.clone()))
    }

    /// Validate timezone, session durations, overlaps, override dates, and local resolution.
    pub fn validate(&self) -> Result<(), CalendarError> {
        let tz = self.parsed_timezone()?;
        for window in &self.weekly_sessions {
            window.open.validate()?;
            window.close.validate()?;
            if window.close_day == window.open_day
                && window.close.seconds_of_day() <= window.open.seconds_of_day()
            {
                return Err(CalendarError::ZeroLengthWindow);
            }
            let start = weekly_start_seconds(window);
            let duration = weekly_duration_seconds(window);
            if duration <= 0 || duration >= SECONDS_PER_WEEK {
                return Err(CalendarError::ZeroLengthWindow);
            }
            let _ = start;
        }
        validate_weekly_overlaps(&self.weekly_sessions)?;

        for (key, windows) in &self.date_overrides {
            let date = parse_date_key(key)?;
            for window in windows {
                window.open.validate()?;
                window.close.validate()?;
                if window.close.seconds_of_day() <= window.open.seconds_of_day() {
                    return Err(CalendarError::ZeroLengthWindow);
                }
                resolve_local(tz, date, window.open)?;
                resolve_local(tz, date, window.close)?;
            }
            for i in 0..windows.len() {
                for j in (i + 1)..windows.len() {
                    let a_open = windows[i].open.seconds_of_day();
                    let a_close = windows[i].close.seconds_of_day();
                    let b_open = windows[j].open.seconds_of_day();
                    let b_close = windows[j].close.seconds_of_day();
                    if a_open < b_close && b_open < a_close {
                        return Err(CalendarError::OverlappingWindows);
                    }
                }
            }
        }
        Ok(())
    }

    /// Whether the symbol is open for trading at `ts`.
    pub fn is_open(&self, ts: Timestamp) -> bool {
        let Ok(tz) = self.parsed_timezone() else {
            return false;
        };
        let Some(date) = local_date(tz, ts) else {
            return false;
        };
        let seconds = ts.as_micros() / 1_000_000;
        let Ok(now) = i64::try_from(seconds) else {
            return false;
        };
        if self.has_override(date) {
            return self
                .sessions_on(tz, date)
                .into_iter()
                .any(|(open, close)| now >= open && now < close);
        }
        for offset in -6..=0 {
            let Some(day) = date.checked_add_signed(Duration::days(offset)) else {
                continue;
            };
            if self
                .sessions_on(tz, day)
                .into_iter()
                .any(|(open, close)| now >= open && now < close)
            {
                return true;
            }
        }
        false
    }

    /// First session close strictly after `ts`.
    pub fn next_close(&self, ts: Timestamp) -> Option<Timestamp> {
        let tz = self.parsed_timezone().ok()?;
        let date = local_date(tz, ts)?;
        let now = i64::try_from(ts.as_micros() / 1_000_000).ok()?;
        let mut best: Option<i64> = None;
        for offset in -6..=NEXT_SEARCH_DAYS {
            let Some(day) = date.checked_add_signed(Duration::days(offset)) else {
                continue;
            };
            for (_open, close) in self.sessions_on(tz, day) {
                if close > now && best.map(|b| close < b).unwrap_or(true) {
                    best = Some(close);
                }
            }
            if let Some(found) = best {
                if let Some(next_day) = day.checked_add_signed(Duration::days(1)) {
                    let midnight = LocalTime {
                        hour: 0,
                        minute: 0,
                        second: 0,
                    };
                    if let Ok(next_start) = resolve_local(tz, next_day, midnight) {
                        if next_start >= found {
                            return timestamp_from_seconds(found);
                        }
                    }
                }
            }
        }
        best.and_then(timestamp_from_seconds)
    }

    /// First session open strictly after `ts`.
    pub fn next_open(&self, ts: Timestamp) -> Option<Timestamp> {
        let tz = self.parsed_timezone().ok()?;
        let date = local_date(tz, ts)?;
        let now = i64::try_from(ts.as_micros() / 1_000_000).ok()?;
        let mut best: Option<i64> = None;
        for offset in -1..=NEXT_SEARCH_DAYS {
            let Some(day) = date.checked_add_signed(Duration::days(offset)) else {
                continue;
            };
            for (open, _close) in self.sessions_on(tz, day) {
                if open > now && best.map(|b| open < b).unwrap_or(true) {
                    best = Some(open);
                }
            }
            if let Some(found) = best {
                if let Some(next_day) = day.checked_add_signed(Duration::days(1)) {
                    let midnight = LocalTime {
                        hour: 0,
                        minute: 0,
                        second: 0,
                    };
                    if let Ok(next_start) = resolve_local(tz, next_day, midnight) {
                        if next_start >= found {
                            return timestamp_from_seconds(found);
                        }
                    }
                }
            }
        }
        best.and_then(timestamp_from_seconds)
    }

    fn has_override(&self, date: NaiveDate) -> bool {
        let key = date.format("%Y-%m-%d").to_string();
        self.date_overrides.contains_key(&key)
    }

    fn sessions_on(&self, tz: Tz, date: NaiveDate) -> Vec<(i64, i64)> {
        let key = date.format("%Y-%m-%d").to_string();
        if let Some(overrides) = self.date_overrides.get(&key) {
            let mut out = Vec::with_capacity(overrides.len());
            for window in overrides {
                if let (Ok(open), Ok(close)) = (
                    resolve_local(tz, date, window.open),
                    resolve_local(tz, date, window.close),
                ) {
                    if close > open {
                        out.push((open, close));
                    }
                }
            }
            return out;
        }
        let weekday = Weekday::from_chrono(date.weekday());
        let mut out = Vec::new();
        for window in &self.weekly_sessions {
            if window.open_day != weekday {
                continue;
            }
            let Ok(open) = resolve_local(tz, date, window.open) else {
                continue;
            };
            let day_delta = (window.close_day.index() - window.open_day.index()).rem_euclid(7);
            let Some(close_date) = date.checked_add_signed(Duration::days(day_delta)) else {
                continue;
            };
            let Ok(close) = resolve_local(tz, close_date, window.close) else {
                continue;
            };
            if close > open {
                out.push((open, close));
            }
        }
        out
    }
}

fn weekly_start_seconds(window: &WeeklySessionWindow) -> i64 {
    window.open_day.index() * SECONDS_PER_DAY + window.open.seconds_of_day()
}

fn weekly_duration_seconds(window: &WeeklySessionWindow) -> i64 {
    let start = weekly_start_seconds(window);
    let end = window.close_day.index() * SECONDS_PER_DAY + window.close.seconds_of_day();
    (end - start).rem_euclid(SECONDS_PER_WEEK)
}

fn validate_weekly_overlaps(windows: &[WeeklySessionWindow]) -> Result<(), CalendarError> {
    let intervals: Vec<(i64, i64)> = windows
        .iter()
        .map(|window| {
            let start = weekly_start_seconds(window);
            let duration = weekly_duration_seconds(window);
            (start, start + duration)
        })
        .collect();
    for i in 0..intervals.len() {
        for j in (i + 1)..intervals.len() {
            let (a_start, a_end) = intervals[i];
            let (b_start, b_end) = intervals[j];
            for shift in [-SECONDS_PER_WEEK, 0, SECONDS_PER_WEEK] {
                let b_start_s = b_start + shift;
                let b_end_s = b_end + shift;
                if a_start < b_end_s && b_start_s < a_end {
                    return Err(CalendarError::OverlappingWindows);
                }
            }
        }
    }
    Ok(())
}

fn parse_date_key(key: &str) -> Result<NaiveDate, CalendarError> {
    let date = NaiveDate::parse_from_str(key, "%Y-%m-%d")
        .map_err(|_| CalendarError::InvalidDate(key.to_string()))?;
    if date.format("%Y-%m-%d").to_string() != key {
        return Err(CalendarError::InvalidDate(key.to_string()));
    }
    Ok(date)
}

fn local_date(tz: Tz, ts: Timestamp) -> Option<NaiveDate> {
    let seconds = i64::try_from(ts.as_micros() / 1_000_000).ok()?;
    let utc = Utc.timestamp_opt(seconds, 0).single()?;
    Some(tz.from_utc_datetime(&utc.naive_utc()).date_naive())
}

fn resolve_local(tz: Tz, date: NaiveDate, time: LocalTime) -> Result<i64, CalendarError> {
    let naive = date.and_time(time.to_naive_time());
    match tz.from_local_datetime(&naive) {
        LocalResult::Single(dt) => Ok(dt.timestamp()),
        LocalResult::Ambiguous(first, second) => Ok(first.timestamp().min(second.timestamp())),
        LocalResult::None => {
            for delta in 1..=MAX_DST_GAP_PROBE_SECONDS {
                let shifted = naive + Duration::seconds(delta);
                match tz.from_local_datetime(&shifted) {
                    LocalResult::Single(dt) => return Ok(dt.timestamp()),
                    LocalResult::Ambiguous(first, second) => {
                        return Ok(first.timestamp().min(second.timestamp()));
                    }
                    LocalResult::None => {}
                }
            }
            Err(CalendarError::UnresolvedLocalTime)
        }
    }
}

fn timestamp_from_seconds(seconds: i64) -> Option<Timestamp> {
    u64::try_from(seconds)
        .ok()
        .and_then(|value| value.checked_mul(1_000_000))
        .map(Timestamp::from_micros)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::NaiveDate;
    use std::collections::BTreeMap;

    fn lt(hour: u8, minute: u8) -> LocalTime {
        LocalTime {
            hour,
            minute,
            second: 0,
        }
    }

    fn utc(y: i32, m: u32, d: u32, h: u32, min: u32) -> Timestamp {
        let date = NaiveDate::from_ymd_opt(y, m, d).unwrap();
        let seconds = resolve_local(
            chrono_tz::UTC,
            date,
            LocalTime {
                hour: u8::try_from(h).unwrap(),
                minute: u8::try_from(min).unwrap(),
                second: 0,
            },
        )
        .unwrap();
        timestamp_from_seconds(seconds).unwrap()
    }

    fn daily_window(day: Weekday, open: (u8, u8), close: (u8, u8)) -> WeeklySessionWindow {
        WeeklySessionWindow {
            open_day: day,
            open: lt(open.0, open.1),
            close_day: day,
            close: lt(close.0, close.1),
        }
    }

    #[test]
    fn demo_daily_utc_calendar_is_247_and_day_expires_next_midnight() {
        let cal = TradingCalendar::daily_utc_247();
        cal.validate().unwrap();
        let ts = utc(2024, 1, 1, 12, 34);
        assert!(cal.is_open(ts));
        assert!(cal.is_open(utc(2024, 1, 1, 0, 0)));
        assert_eq!(cal.next_close(ts), Some(utc(2024, 1, 2, 0, 0)));
        assert_eq!(
            cal.next_close(utc(2024, 1, 1, 0, 0)),
            Some(utc(2024, 1, 2, 0, 0))
        );
        assert_eq!(cal.next_open(ts), Some(utc(2024, 1, 2, 0, 0)));
        assert!(!TradingCalendar::closed_utc().is_open(ts));
        assert_eq!(TradingCalendar::closed_utc().next_close(ts), None);
    }

    #[test]
    fn breaks_holidays_and_early_close_overrides() {
        let mut overrides = BTreeMap::new();
        overrides.insert("2024-07-04".to_string(), Vec::new());
        overrides.insert(
            "2024-07-03".to_string(),
            vec![LocalSessionWindow {
                open: lt(9, 30),
                close: lt(13, 0),
            }],
        );
        let mut weekly = Vec::new();
        for day in [
            Weekday::Monday,
            Weekday::Tuesday,
            Weekday::Wednesday,
            Weekday::Thursday,
            Weekday::Friday,
        ] {
            weekly.push(daily_window(day, (9, 30), (12, 0)));
            weekly.push(daily_window(day, (13, 0), (16, 0)));
        }
        let cal = TradingCalendar::new("America/New_York", weekly, overrides, None).unwrap();
        let tz: Tz = "America/New_York".parse().unwrap();
        let at = |y, m, d, h, min| {
            let date = NaiveDate::from_ymd_opt(y, m, d).unwrap();
            let seconds = resolve_local(tz, date, lt(h, min)).unwrap();
            timestamp_from_seconds(seconds).unwrap()
        };
        // 2024-07-01 is Monday.
        assert!(cal.is_open(at(2024, 7, 1, 10, 0)));
        assert!(!cal.is_open(at(2024, 7, 1, 12, 30)));
        assert!(cal.is_open(at(2024, 7, 1, 13, 30)));
        assert!(!cal.is_open(at(2024, 7, 1, 16, 30)));
        assert!(!cal.is_open(at(2024, 7, 6, 10, 0)));
        // Early close override on 2024-07-03.
        assert!(cal.is_open(at(2024, 7, 3, 12, 59)));
        assert!(!cal.is_open(at(2024, 7, 3, 13, 0)));
        assert_eq!(
            cal.next_close(at(2024, 7, 3, 9, 0)),
            Some(at(2024, 7, 3, 13, 0))
        );
        // Holiday override on 2024-07-04.
        assert!(!cal.is_open(at(2024, 7, 4, 10, 0)));
        assert_eq!(
            cal.next_close(at(2024, 7, 3, 14, 0)),
            Some(at(2024, 7, 5, 12, 0))
        );
    }

    #[test]
    fn dst_spring_forward_nonexistent_time_moves_to_first_valid_instant() {
        let weekly = vec![WeeklySessionWindow {
            open_day: Weekday::Sunday,
            open: lt(2, 30),
            close_day: Weekday::Sunday,
            close: lt(4, 0),
        }];
        let cal = TradingCalendar::new("America/New_York", weekly, BTreeMap::new(), None).unwrap();
        let tz: Tz = "America/New_York".parse().unwrap();
        let date = NaiveDate::from_ymd_opt(2024, 3, 10).unwrap();
        let open = timestamp_from_seconds(resolve_local(tz, date, lt(2, 30)).unwrap()).unwrap();
        assert_eq!(open, utc(2024, 3, 10, 7, 0));
        assert!(!cal.is_open(utc(2024, 3, 10, 6, 59)));
        assert!(cal.is_open(open));
        assert!(cal.is_open(utc(2024, 3, 10, 7, 59)));
        assert!(!cal.is_open(utc(2024, 3, 10, 8, 0)));
        assert_eq!(cal.next_open(utc(2024, 3, 10, 0, 0)), Some(open));
    }

    #[test]
    fn dst_fall_back_ambiguous_time_uses_earliest_occurrence() {
        let weekly = vec![WeeklySessionWindow {
            open_day: Weekday::Sunday,
            open: lt(1, 30),
            close_day: Weekday::Sunday,
            close: lt(2, 0),
        }];
        let cal = TradingCalendar::new("America/New_York", weekly, BTreeMap::new(), None).unwrap();
        let tz: Tz = "America/New_York".parse().unwrap();
        let date = NaiveDate::from_ymd_opt(2024, 11, 3).unwrap();
        let open = timestamp_from_seconds(resolve_local(tz, date, lt(1, 30)).unwrap()).unwrap();
        assert_eq!(open, utc(2024, 11, 3, 5, 30));
        assert!(cal.is_open(utc(2024, 11, 3, 5, 30)));
        assert!(cal.is_open(utc(2024, 11, 3, 6, 30)));
        assert!(!cal.is_open(utc(2024, 11, 3, 7, 1)));
        assert_eq!(cal.next_open(utc(2024, 11, 3, 0, 0)), Some(open));
    }

    #[test]
    fn overnight_and_weekend_wrap_windows() {
        let weekly = vec![
            WeeklySessionWindow {
                open_day: Weekday::Monday,
                open: lt(22, 0),
                close_day: Weekday::Tuesday,
                close: lt(2, 0),
            },
            WeeklySessionWindow {
                open_day: Weekday::Friday,
                open: lt(22, 0),
                close_day: Weekday::Monday,
                close: lt(1, 0),
            },
        ];
        let cal = TradingCalendar::new("UTC", weekly, BTreeMap::new(), None).unwrap();
        assert!(cal.is_open(utc(2024, 1, 1, 23, 0)));
        assert!(cal.is_open(utc(2024, 1, 2, 1, 59)));
        assert!(!cal.is_open(utc(2024, 1, 2, 2, 0)));
        // 2024-01-05 is Friday, 2024-01-08 is Monday.
        assert!(cal.is_open(utc(2024, 1, 5, 22, 0)));
        assert!(cal.is_open(utc(2024, 1, 7, 12, 0)));
        assert!(cal.is_open(utc(2024, 1, 8, 0, 59)));
        assert!(!cal.is_open(utc(2024, 1, 8, 1, 0)));
        assert_eq!(
            cal.next_close(utc(2024, 1, 8, 0, 30)),
            Some(utc(2024, 1, 8, 1, 0))
        );
    }

    #[test]
    fn invalid_calendars_are_rejected() {
        assert!(matches!(
            TradingCalendar::new("Mars/Olympus", Vec::new(), BTreeMap::new(), None),
            Err(CalendarError::InvalidTimezone(_))
        ));
        let zero = TradingCalendar::new(
            "UTC",
            vec![daily_window(Weekday::Monday, (10, 0), (10, 0))],
            BTreeMap::new(),
            None,
        );
        assert_eq!(zero, Err(CalendarError::ZeroLengthWindow));
        let overlap = TradingCalendar::new(
            "UTC",
            vec![
                daily_window(Weekday::Monday, (9, 0), (12, 0)),
                daily_window(Weekday::Monday, (11, 0), (13, 0)),
            ],
            BTreeMap::new(),
            None,
        );
        assert_eq!(overlap, Err(CalendarError::OverlappingWindows));
        let mut bad_override = BTreeMap::new();
        bad_override.insert(
            "2024-13-40".to_string(),
            vec![LocalSessionWindow {
                open: lt(9, 0),
                close: lt(10, 0),
            }],
        );
        assert!(matches!(
            TradingCalendar::new("UTC", Vec::new(), bad_override, None),
            Err(CalendarError::InvalidDate(_))
        ));
        let mut overlap_override = BTreeMap::new();
        overlap_override.insert(
            "2024-01-01".to_string(),
            vec![
                LocalSessionWindow {
                    open: lt(9, 0),
                    close: lt(12, 0),
                },
                LocalSessionWindow {
                    open: lt(11, 0),
                    close: lt(13, 0),
                },
            ],
        );
        assert_eq!(
            TradingCalendar::new("UTC", Vec::new(), overlap_override, None),
            Err(CalendarError::OverlappingWindows)
        );
        assert!(LocalTime::new(24, 0, 0).is_err());
    }
}
