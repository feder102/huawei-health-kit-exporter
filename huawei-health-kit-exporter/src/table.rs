// Copyright (c) 2026 Jan Holthuis <jan.holthuis@rub.de>
//
// This Source Code Form is subject to the terms of the Mozilla Public License, v. 2.0. If a copy
// of the MPL was not distributed with this file, You can obtain one at
// http://mozilla.org/MPL/2.0/.
//
// SPDX-License-Identifier: MPL-2.0

//! Flattening Health Kit objects into spreadsheet rows.
//!
//! A row is a list of named cells. Every data type gets its own table, whose columns are the
//! fixed ones (times, data collector, ...) followed by the data type's fields, in the order they
//! are first seen. A field that appears later becomes a new column, so new data types and fields
//! need no code changes. Map fields become one column per key, named `field.key`.

use chrono::{DateTime, Datelike, TimeZone};
use huawei_health_kit::{ActivityRecord, HealthRecord, SamplePoint, SamplePointValue};
use serde_json::Value;

/// The table of activity (exercise) records.
pub const ACTIVITY_TABLE: &str = "activity-records";

/// The table that lists the data collectors (devices and apps).
pub const COLLECTORS_TABLE: &str = "data-collectors";

/// A row: cells by column name, in column order.
#[derive(Debug, Clone, PartialEq)]
pub struct Row {
    /// The start time, in nanoseconds since the Unix epoch.
    pub start: i64,
    pub cells: Vec<(String, Value)>,
}

/// The table name for a data type: its name without the `com.huawei.` prefix.
pub fn table_name(data_type: &str) -> String {
    data_type
        .strip_prefix("com.huawei.")
        .unwrap_or(data_type)
        .to_owned()
}

/// A local time, in a format Google Sheets parses as a date and time in every locale.
pub fn format_time<Tz: TimeZone>(nanos: i64, tz: &Tz) -> String
where
    Tz::Offset: std::fmt::Display,
{
    DateTime::from_timestamp_nanos(nanos)
        .with_timezone(tz)
        .format("%Y-%m-%d %H:%M:%S")
        .to_string()
}

/// The year of a time, in `tz`. Rows are split into one spreadsheet per year.
pub fn year<Tz: TimeZone>(nanos: i64, tz: &Tz) -> i32 {
    DateTime::from_timestamp_nanos(nanos)
        .with_timezone(tz)
        .year()
}

/// A text cell. Text that Sheets would read as a formula is kept as text.
pub fn text(value: &str) -> Value {
    if value.starts_with(['=', '+', '-', '@']) {
        Value::String(format!("'{value}"))
    } else {
        Value::String(value.to_owned())
    }
}

pub fn sample_point_row<Tz: TimeZone>(collector_id: &str, point: &SamplePoint, tz: &Tz) -> Row
where
    Tz::Offset: std::fmt::Display,
{
    let mut cells = vec![
        cell("start", format_time(point.start_time, tz)),
        cell("end", format_time(point.end_time, tz)),
        ("collector".to_owned(), text(collector_id)),
    ];
    cells.extend(field_cells(&point.value, ""));
    Row {
        start: point.start_time,
        cells,
    }
}

pub fn health_record_row<Tz: TimeZone>(collector_id: &str, record: &HealthRecord, tz: &Tz) -> Row
where
    Tz::Offset: std::fmt::Display,
{
    let mut cells = vec![
        cell("start", format_time(record.start_time, tz)),
        cell("end", format_time(record.end_time, tz)),
        ("collector".to_owned(), text(collector_id)),
        ("id".to_owned(), optional_text(record.id.as_deref())),
        (
            "time_zone".to_owned(),
            optional_text(record.time_zone.as_deref()),
        ),
    ];
    cells.extend(field_cells(&record.value, ""));
    Row {
        start: record.start_time,
        cells,
    }
}

/// An activity record, with its summary: each summary data type's fields become columns named
/// after the data type, such as `continuous.steps.total.steps`.
pub fn activity_record_row<Tz: TimeZone>(record: &ActivityRecord, tz: &Tz) -> Row
where
    Tz::Offset: std::fmt::Display,
{
    let device = record
        .device_info
        .as_ref()
        .map(|d| format!("{} {}", d.manufacturer, d.model_num));
    let mut cells = vec![
        cell("start", format_time(record.start_time, tz)),
        cell("end", format_time(record.end_time, tz)),
        ("id".to_owned(), text(&record.id)),
        ("name".to_owned(), text(&record.name)),
        ("activity_type".to_owned(), record.activity_type.into()),
        (
            "duration_min".to_owned(),
            minutes(record.end_time - record.start_time),
        ),
        (
            "active_time_min".to_owned(),
            // `activeTime` is in milliseconds.
            record
                .active_time
                .map_or(Value::Null, |ms| minutes(ms.saturating_mul(1_000_000))),
        ),
        ("time_zone".to_owned(), text(&record.time_zone)),
        ("device".to_owned(), optional_text(device.as_deref())),
        (
            "app".to_owned(),
            optional_text(record.app_info.app_name.as_deref()),
        ),
    ];
    let summaries = record.activity_summary.data_summary.iter().flatten();
    for summary in summaries {
        let prefix = format!("{}.", table_name(&summary.data_type_name));
        cells.extend(field_cells(&summary.value, &prefix));
    }
    Row {
        start: record.start_time,
        cells,
    }
}

fn cell(name: &str, value: String) -> (String, Value) {
    (name.to_owned(), Value::String(value))
}

fn optional_text(value: Option<&str>) -> Value {
    value.map_or(Value::Null, text)
}

/// Nanoseconds as minutes, to one decimal.
fn minutes(nanos: i64) -> Value {
    let minutes = (nanos as f64 / 6e10 * 10.0).round() / 10.0;
    serde_json::Number::from_f64(minutes).map_or(Value::Null, Value::Number)
}

fn field_cells(values: &[SamplePointValue], prefix: &str) -> Vec<(String, Value)> {
    let mut cells = Vec::new();
    for value in values {
        let name = format!("{prefix}{}", value.field_name);
        if let Some(map) = &value.map_value {
            for entry in map {
                let v = &entry.value;
                let cell = scalar(
                    v.integer_value,
                    v.long_value,
                    v.float_value,
                    &v.string_value,
                );
                cells.push((format!("{name}.{}", entry.key), cell));
            }
        } else {
            let cell = scalar(
                value.integer_value,
                value.long_value,
                value.float_value,
                &value.string_value,
            );
            cells.push((name, cell));
        }
    }
    cells
}

fn scalar(
    integer: Option<i32>,
    long: Option<i64>,
    float: Option<f64>,
    string: &Option<String>,
) -> Value {
    if let Some(v) = integer {
        v.into()
    } else if let Some(v) = long {
        v.into()
    } else if let Some(v) = float {
        serde_json::Number::from_f64(v).map_or(Value::Null, Value::Number)
    } else if let Some(v) = string {
        text(v)
    } else {
        Value::Null
    }
}

/// Adds the columns of `row` that `header` lacks to its end. Returns whether it changed.
pub fn extend_header(header: &mut Vec<String>, row: &Row) -> bool {
    let mut changed = false;
    for (name, _) in &row.cells {
        if !header.contains(name) {
            header.push(name.clone());
            changed = true;
        }
    }
    changed
}

/// The row's cells in the order of `header`, which must contain all of its columns.
pub fn layout(header: &[String], row: &Row) -> Vec<Value> {
    let mut values = vec![Value::Null; header.len()];
    for (name, value) in &row.cells {
        if let Some(index) = header.iter().position(|h| h == name) {
            values[index] = value.clone();
        }
    }
    // Trailing empty cells need not be sent.
    while values.last() == Some(&Value::Null) {
        values.pop();
    }
    values
        .into_iter()
        .map(|v| if v.is_null() { Value::from("") } else { v })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::FixedOffset;
    use serde_json::json;

    fn point(json: Value) -> SamplePoint {
        serde_json::from_value(json).unwrap()
    }

    fn utc_minus_3() -> FixedOffset {
        FixedOffset::west_opt(3 * 3600).unwrap()
    }

    #[test]
    fn table_names_drop_the_vendor_prefix() {
        assert_eq!(
            table_name("com.huawei.continuous.steps.delta"),
            "continuous.steps.delta"
        );
        assert_eq!(table_name("other.type"), "other.type");
    }

    #[test]
    fn times_are_local() {
        // 2026-01-01T00:00:00Z
        let nanos = 1_767_225_600_000_000_000;
        assert_eq!(format_time(nanos, &utc_minus_3()), "2025-12-31 21:00:00");
        assert_eq!(year(nanos, &utc_minus_3()), 2025);
        assert_eq!(year(nanos, &chrono::Utc), 2026);
    }

    #[test]
    fn sample_points_become_rows_with_one_column_per_field() {
        let point = point(json!({
            "dataTypeName": "com.huawei.continuous.steps.delta",
            "startTime": 1_767_225_600_000_000_000_i64,
            "endTime": 1_767_225_660_000_000_000_i64,
            "value": [
                {"fieldName": "steps_delta", "integerValue": 42},
                {"fieldName": "zones", "mapValue": [
                    {"key": "fat", "value": {"floatValue": 1.5}},
                ]},
            ],
        }));
        let row = sample_point_row("collector-1", &point, &chrono::Utc);
        assert_eq!(row.start, 1_767_225_600_000_000_000);
        assert_eq!(
            row.cells,
            vec![
                ("start".into(), json!("2026-01-01 00:00:00")),
                ("end".into(), json!("2026-01-01 00:01:00")),
                ("collector".into(), json!("collector-1")),
                ("steps_delta".into(), json!(42)),
                ("zones.fat".into(), json!(1.5)),
            ]
        );
    }

    #[test]
    fn formulas_stay_text() {
        assert_eq!(text("=HYPERLINK()"), json!("'=HYPERLINK()"));
        assert_eq!(text("Watch 4"), json!("Watch 4"));
    }

    #[test]
    fn header_grows_and_rows_follow_it() {
        let mut header = vec!["start".to_owned(), "b".to_owned()];
        let row = Row {
            start: 0,
            cells: vec![
                ("c".into(), json!(3)),
                ("start".into(), json!("x")),
                ("d".into(), Value::Null),
            ],
        };
        assert!(extend_header(&mut header, &row));
        assert_eq!(header, ["start", "b", "c", "d"]);
        assert!(!extend_header(&mut header, &row));
        assert_eq!(layout(&header, &row), vec![json!("x"), json!(""), json!(3)]);
    }

    #[test]
    fn minutes_are_rounded() {
        assert_eq!(minutes(90 * 1_000_000_000), json!(1.5));
    }
}
