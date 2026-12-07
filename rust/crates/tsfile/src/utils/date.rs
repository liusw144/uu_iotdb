// Ported from: rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/utils/DateUtils.java#DateUtils

use crate::error::{Result, TsFileError};

pub const EMPTY_DATE_INT: i32 = 10_000_101;

/// Formats a TsFile integer date (`YYYYMMDD`) into `"YYYY-MM-DD"`.
#[inline]
pub fn format_date(date: i32) -> String {
    let year = date / 10_000;
    let month = (date / 100) % 100;
    let day = date % 100;
    format!("{year}-{month:02}-{day:02}")
}

#[inline]
const fn is_leap_year(year: i32) -> bool {
    (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0)
}

#[inline]
const fn days_in_month(year: i32, month: i32) -> Option<i32> {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => Some(31),
        4 | 6 | 9 | 11 => Some(30),
        2 => Some(if is_leap_year(year) { 29 } else { 28 }),
        _ => None,
    }
}

/// Validates `(year, month, day)` and converts to `YYYYMMDD` integer (`1000 <= year <= 9999`).
pub fn ymd_to_date_int(year: i32, month: i32, day: i32) -> Result<i32> {
    if !(1000..=9999).contains(&year) {
        return Err(TsFileError::InvalidDate(format!(
            "year out of range [1000, 9999]: {year}"
        )));
    }
    let Some(max_day) = days_in_month(year, month) else {
        return Err(TsFileError::InvalidDate(format!("invalid month: {month}")));
    };
    if !(1..=max_day).contains(&day) {
        return Err(TsFileError::InvalidDate(format!(
            "invalid day {day} for {year}-{month:02}"
        )));
    }
    Ok(year * 10_000 + month * 100 + day)
}

/// Validates a `YYYYMMDD` integer and splits it into `(year, month, day)`.
pub fn parse_int_to_ymd(date: i32) -> Result<(i32, i32, i32)> {
    let year = date / 10_000;
    let month = (date / 100) % 100;
    let day = date % 100;
    let _ = ymd_to_date_int(year, month, day)?;
    Ok((year, month, day))
}

/// Parses ISO local date `"YYYY-MM-DD"` into `YYYYMMDD` (`DateUtils.parseDateExpressionToInt`).
pub fn parse_date_expression_to_int(expr: &str) -> Result<i32> {
    if expr.is_empty() {
        return Err(TsFileError::InvalidDate(
            "empty date expression".to_string(),
        ));
    }
    let parts: Vec<&str> = expr.split('-').collect();
    if parts.len() != 3 || parts[0].len() != 4 || parts[1].len() != 2 || parts[2].len() != 2 {
        return Err(TsFileError::InvalidDate(expr.to_string()));
    }
    let year: i32 = parts[0]
        .parse()
        .map_err(|_| TsFileError::InvalidDate(expr.to_string()))?;
    let month: i32 = parts[1]
        .parse()
        .map_err(|_| TsFileError::InvalidDate(expr.to_string()))?;
    let day: i32 = parts[2]
        .parse()
        .map_err(|_| TsFileError::InvalidDate(expr.to_string()))?;
    ymd_to_date_int(year, month, day)
}
