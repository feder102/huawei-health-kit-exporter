// Copyright (c) 2026 Jan Holthuis <jan.holthuis@rub.de>
//
// This Source Code Form is subject to the terms of the Mozilla Public License, v. 2.0. If a copy
// of the MPL was not distributed with this file, You can obtain one at
// http://mozilla.org/MPL/2.0/.
//
// SPDX-License-Identifier: MPL-2.0

//! Downloading the user's data with the `huawei-health-kit` client, into a [`Sink`]: JSON files
//! ([`JsonDir`]) or Google Sheets ([`crate::sheets`]).
//!
//! For JSON, the output directory gets:
//!
//! - `data-collectors.json`: every data collector (data source) of the user, as one JSON array.
//! - `sample-sets.jsonl`: sampling data (steps, heart rate, ...), one sample set per line. Each
//!   names its data collector in `dataCollectorId`.
//! - `health-records.jsonl`: health records (sleep, ECG, ...), one record per line.
//! - `activity-records.jsonl`: exercise records, one record per line.
//!
//! Every query covers at most 31 days, the API's limit, so the period is split into windows.
//! A failed query is reported and skipped, so that one inaccessible data type does not stop the
//! export. The sink is told, so that it can avoid recording the period as done.

use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use chrono::{DateTime, TimeDelta, Utc};
use huawei_health_kit::{
    ActivityRecord, DataCollector, HealthRecord, HttpClient, SampleSet, data_types,
};

use crate::auth::Session;
use serde::Serialize;

/// The longest period a single query may cover.
const MAX_WINDOW: TimeDelta = TimeDelta::days(31);

/// The largest page size the paginated APIs accept.
const PAGE_SIZE: i32 = 2000;

/// Every activity record source type. Without this filter, the API omits manually entered
/// records (source type 2).
const ALL_SOURCE_TYPES: [i32; 6] = [0, 1, 2, 3, 4, 5];

/// The stream name of activity records, for [`Sink::failed`]. Other streams are named by their
/// data collector ID.
pub const ACTIVITY_STREAM: &str = "activity-records";

pub struct Options<'a> {
    pub since: DateTime<Utc>,
    pub until: DateTime<Utc>,
    /// Only export these data types. Empty: export all.
    pub data_types: &'a [String],
}

/// Where downloaded data goes. The `write` methods may buffer; [`Sink::flush`] is called after
/// each data collector and at the end.
#[allow(async_fn_in_trait)]
pub trait Sink {
    fn collectors(&mut self, collectors: &[DataCollector]) -> Result<()>;
    fn sample_set(&mut self, set: &SampleSet) -> Result<()>;
    fn health_record(&mut self, collector_id: &str, record: &HealthRecord) -> Result<()>;
    fn activity_record(&mut self, record: &ActivityRecord) -> Result<()>;
    /// A query for `stream` (a data collector ID or [`ACTIVITY_STREAM`]) failed: its data from
    /// `start` on is incomplete. Queries run in time order, per stream.
    fn failed(&mut self, stream: &str, start: DateTime<Utc>);
    async fn flush(&mut self) -> Result<()>;
}

#[derive(Default)]
struct Summary {
    collectors: usize,
    sample_sets: usize,
    sample_points: usize,
    health_records: usize,
    activity_records: usize,
    failed_queries: usize,
}

pub async fn export(session: &Session, options: &Options<'_>, sink: &mut impl Sink) -> Result<()> {
    let windows = windows(options.since, options.until);
    let mut summary = Summary::default();

    let collectors = list_data_collectors(&session.client().await?).await?;
    let collectors: Vec<_> = collectors
        .into_iter()
        .filter(|c| {
            options.data_types.is_empty()
                || options.data_types.contains(&c.collector_data_type.name)
        })
        .collect();
    summary.collectors = collectors.len();
    sink.collectors(&collectors)?;
    eprintln!("Found {} data collectors.", collectors.len());

    for collector in &collectors {
        let Some(id) = collector.collector_id.as_deref() else {
            continue;
        };
        let data_type = collector.collector_data_type.name.as_str();
        eprintln!("Downloading {data_type} from {id} ...");
        // Access tokens last an hour; get a current one for each collector.
        let client = &session.client().await?;
        if data_types::HEALTH_RECORDS.contains(&data_type) {
            for (start, end) in &windows {
                let result = download_health_records(client, id, *start, *end, sink).await;
                match result {
                    Ok(count) => summary.health_records += count,
                    Err(error) => summary.failed(sink, id, *start, *end, &error),
                }
            }
        } else {
            for (start, end) in &windows {
                let result = download_sample_sets(client, id, *start, *end, sink).await;
                match result {
                    Ok((sets, points)) => {
                        summary.sample_sets += sets;
                        summary.sample_points += points;
                    }
                    Err(error) => summary.failed(sink, id, *start, *end, &error),
                }
            }
        }
        sink.flush().await?;
    }

    if options.data_types.is_empty() {
        eprintln!("Downloading activity records ...");
        let client = &session.client().await?;
        for (start, end) in &windows {
            match download_activity_records(client, *start, *end, sink).await {
                Ok(count) => summary.activity_records += count,
                Err(error) => summary.failed(sink, ACTIVITY_STREAM, *start, *end, &error),
            }
        }
    }
    sink.flush().await?;

    eprintln!(
        "Downloaded {} data collectors, {} sample sets ({} sample points), {} health records \
         and {} activity records.",
        summary.collectors,
        summary.sample_sets,
        summary.sample_points,
        summary.health_records,
        summary.activity_records,
    );
    if summary.failed_queries > 0 {
        eprintln!(
            "{} queries failed (see above); their data is missing from the export.",
            summary.failed_queries
        );
    }
    Ok(())
}

impl Summary {
    fn failed(
        &mut self,
        sink: &mut impl Sink,
        stream: &str,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
        error: &anyhow::Error,
    ) {
        self.failed_queries += 1;
        eprintln!("  warning: {stream}, {start} to {end}: {error:#}");
        sink.failed(stream, start);
    }
}

async fn list_data_collectors(client: &HttpClient) -> Result<Vec<DataCollector>> {
    let mut collectors = Vec::new();
    let mut cursor = None;
    loop {
        let mut request = client.list_data_collectors_builder();
        if let Some(cursor) = cursor.take() {
            request = request.cursor(cursor);
        }
        let page = request
            .send()
            .await
            .context("failed to list the data collectors")?;
        collectors.extend(page.data_collector);
        match page.cursor {
            Some(next) if !next.is_empty() => cursor = Some(next),
            _ => return Ok(collectors),
        }
    }
}

/// Returns the number of sample sets and sample points written.
async fn download_sample_sets(
    client: &HttpClient,
    collector_id: &str,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    out: &mut impl Sink,
) -> Result<(usize, usize)> {
    // "startTime-endTime", both as 19-digit nanosecond timestamps.
    let sample_set_id = format!("{}-{}", nanos(start)?, nanos(end)?);
    let (mut sets, mut points) = (0, 0);
    let mut cursor = None;
    loop {
        let mut request = client
            .get_sample_set_builder(collector_id, &sample_set_id)
            .limit(PAGE_SIZE);
        if let Some(cursor) = cursor.take() {
            request = request.cursor(cursor);
        }
        let page = request.send().await?;
        if !page.sample_points.is_empty() {
            sets += 1;
            points += page.sample_points.len();
            out.sample_set(&page)?;
        }
        match page.cursor {
            Some(next) if !next.is_empty() => cursor = Some(next),
            _ => return Ok((sets, points)),
        }
    }
}

/// Returns the number of health records written.
async fn download_health_records(
    client: &HttpClient,
    collector_id: &str,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    out: &mut impl Sink,
) -> Result<usize> {
    let mut count = 0;
    let mut cursor = None;
    loop {
        let mut request = client
            .get_health_records_by_timespan_builder(collector_id, nanos(start)?, nanos(end)?)
            .limit(PAGE_SIZE);
        if let Some(cursor) = cursor.take() {
            request = request.cursor(cursor);
        }
        let page = request.send().await?;
        for record in &page.health_records {
            out.health_record(collector_id, record)?;
        }
        count += page.health_records.len();
        match page.cursor {
            Some(next) if !next.is_empty() => cursor = Some(next),
            _ => return Ok(count),
        }
    }
}

/// Returns the number of activity records written.
async fn download_activity_records(
    client: &HttpClient,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    out: &mut impl Sink,
) -> Result<usize> {
    // Unlike the other APIs, this one takes milliseconds.
    let (start, end) = (
        start.timestamp_millis().to_string(),
        end.timestamp_millis().to_string(),
    );
    let mut count = 0;
    let mut cursor = None;
    loop {
        let mut request = client
            .list_activity_records_builder(&start, &end)
            .source_type(ALL_SOURCE_TYPES.to_vec());
        if let Some(cursor) = cursor.take() {
            request = request.cursor(cursor);
        }
        let page = request.send().await?;
        for record in page.activity_record.iter().flatten() {
            out.activity_record(record)?;
            count += 1;
        }
        match (page.has_more_data, page.cursor) {
            (Some(true), Some(next)) if !next.is_empty() => cursor = Some(next),
            _ => return Ok(count),
        }
    }
}

/// Splits `[since, until)` into consecutive windows of at most [`MAX_WINDOW`].
fn windows(since: DateTime<Utc>, until: DateTime<Utc>) -> Vec<(DateTime<Utc>, DateTime<Utc>)> {
    let mut windows = Vec::new();
    let mut start = since;
    while start < until {
        let end = (start + MAX_WINDOW).min(until);
        windows.push((start, end));
        start = end;
    }
    windows
}

/// The API's timestamp format: nanoseconds since the Unix epoch.
fn nanos(time: DateTime<Utc>) -> Result<i64> {
    time.timestamp_nanos_opt()
        .with_context(|| format!("{time} is out of range"))
}

fn write_json(path: &Path, value: &impl Serialize) -> Result<()> {
    let mut file = BufWriter::new(
        File::create(path).with_context(|| format!("failed to create {}", path.display()))?,
    );
    serde_json::to_writer_pretty(&mut file, value)?;
    writeln!(file)?;
    file.flush()?;
    Ok(())
}

/// A directory of JSON files, as described in the module docs.
pub struct JsonDir {
    dir: PathBuf,
    sample_sets: JsonLines,
    health_records: JsonLines,
    /// Created with the first record, so that a run limited to data types has no such file.
    activity_records: Option<JsonLines>,
}

impl JsonDir {
    pub fn create(dir: &Path) -> Result<Self> {
        std::fs::create_dir_all(dir)
            .with_context(|| format!("failed to create {}", dir.display()))?;
        Ok(Self {
            dir: dir.to_owned(),
            sample_sets: JsonLines::create(&dir.join("sample-sets.jsonl"))?,
            health_records: JsonLines::create(&dir.join("health-records.jsonl"))?,
            activity_records: None,
        })
    }
}

impl Sink for JsonDir {
    fn collectors(&mut self, collectors: &[DataCollector]) -> Result<()> {
        write_json(&self.dir.join("data-collectors.json"), &collectors)
    }

    fn sample_set(&mut self, set: &SampleSet) -> Result<()> {
        self.sample_sets.write(set)
    }

    fn health_record(&mut self, _collector_id: &str, record: &HealthRecord) -> Result<()> {
        self.health_records.write(record)
    }

    fn activity_record(&mut self, record: &ActivityRecord) -> Result<()> {
        let file = match &mut self.activity_records {
            Some(file) => file,
            None => self
                .activity_records
                .insert(JsonLines::create(&self.dir.join("activity-records.jsonl"))?),
        };
        file.write(record)
    }

    fn failed(&mut self, _stream: &str, _start: DateTime<Utc>) {}

    async fn flush(&mut self) -> Result<()> {
        self.sample_sets.flush()?;
        self.health_records.flush()?;
        if let Some(file) = &mut self.activity_records {
            file.flush()?;
        }
        Ok(())
    }
}

/// A file with one JSON value per line.
struct JsonLines(BufWriter<File>);

impl JsonLines {
    fn create(path: &Path) -> Result<Self> {
        let file =
            File::create(path).with_context(|| format!("failed to create {}", path.display()))?;
        Ok(Self(BufWriter::new(file)))
    }

    fn write(&mut self, value: &impl Serialize) -> Result<()> {
        serde_json::to_writer(&mut self.0, value)?;
        self.0.write_all(b"\n")?;
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        self.0.flush()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn utc(s: &str) -> DateTime<Utc> {
        s.parse().unwrap()
    }

    #[test]
    fn windows_cover_the_period_in_31_day_steps() {
        let since = utc("2026-01-01T00:00:00Z");
        let until = utc("2026-03-15T12:00:00Z");
        let windows = windows(since, until);
        assert_eq!(windows.len(), 3);
        assert_eq!(windows[0], (since, utc("2026-02-01T00:00:00Z")));
        assert_eq!(
            windows[1],
            (utc("2026-02-01T00:00:00Z"), utc("2026-03-04T00:00:00Z"))
        );
        assert_eq!(windows[2], (utc("2026-03-04T00:00:00Z"), until));
        assert!(
            windows
                .iter()
                .all(|(start, end)| *end - *start <= MAX_WINDOW)
        );
    }

    #[test]
    fn empty_period_has_no_windows() {
        let time = utc("2026-01-01T00:00:00Z");
        assert!(windows(time, time).is_empty());
    }

    #[test]
    fn nanosecond_timestamps_have_19_digits() {
        let id = nanos(utc("2026-01-01T00:00:00Z")).unwrap().to_string();
        assert_eq!(id, "1767225600000000000");
    }
}
