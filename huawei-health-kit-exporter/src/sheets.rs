// Copyright (c) 2026 Jan Holthuis <jan.holthuis@rub.de>
//
// This Source Code Form is subject to the terms of the Mozilla Public License, v. 2.0. If a copy
// of the MPL was not distributed with this file, You can obtain one at
// http://mozilla.org/MPL/2.0/.
//
// SPDX-License-Identifier: MPL-2.0

//! Syncing the downloaded data into Google Sheets, incrementally.
//!
//! Layout, built to keep working as the data grows:
//!
//! - **One spreadsheet per year** ("Huawei Health 2026"), created when the year's first row
//!   arrives. A spreadsheet holds at most 10 million cells; a watch that records heart rate every
//!   minute fills a few million per year.
//! - **One sheet (tab) per data type**, such as `continuous.steps.delta`, with a header row. A
//!   field that shows up later becomes a new column. Activity records go to `activity-records`,
//!   and `data-collectors` lists the devices and apps that the `collector` column refers to.
//! - **Rows are only appended**, in large batches, so a run costs a handful of API requests per
//!   data type, whatever the amount of data.
//!
//! What has been written is kept in a local state file: the spreadsheet of each year, the period
//! covered so far, and the keys of the rows of the last few days. A run without `--since`
//! continues where the last one ended, going back `overlap` to pick up data that the watch
//! uploaded late; rows from that overlap that were already written are recognized by their key
//! and skipped. When a query fails, the period is only recorded as covered up to the failure,
//! so the next run fetches the missing data again.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use chrono::{DateTime, Local, TimeDelta, Utc};
use huawei_health_kit::{ActivityRecord, DataCollector, HealthRecord, SampleSet};
use reqwest::{Method, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use url::Url;

use crate::export::{ACTIVITY_STREAM, Sink};
use crate::google::GoogleAuth;
use crate::table::{self, ACTIVITY_TABLE, COLLECTORS_TABLE, Row};

const SHEETS_API: &str = "https://sheets.googleapis.com/v4/spreadsheets";

/// Rows per append request. Requests should stay well below 10 MB.
const APPEND_CHUNK: usize = 5000;

/// Attempts per request; rate limit (429) and server errors are retried with backoff.
const ATTEMPTS: u32 = 7;

/// The local record of what has been written.
#[derive(Default, Serialize, Deserialize)]
pub struct State {
    /// The spreadsheet ID of each year.
    spreadsheets: BTreeMap<i32, String>,
    /// The period whose data has been written, in full.
    covered: Option<Period>,
    /// Keys of written rows that start at or after `key_floor`, by stream, with their start.
    /// Rows in `covered` that start before `key_floor` are known to be written.
    key_floor: Option<i64>,
    keys: BTreeMap<String, BTreeMap<String, i64>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct Period {
    pub from: DateTime<Utc>,
    pub until: DateTime<Utc>,
}

impl State {
    pub fn load(path: &Path) -> Result<Self> {
        match std::fs::read_to_string(path) {
            Ok(content) => serde_json::from_str(&content)
                .with_context(|| format!("failed to parse the sync state {}", path.display())),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Self::default()),
            Err(error) => Err(error)
                .with_context(|| format!("failed to read the sync state {}", path.display())),
        }
    }

    fn save(&self, path: &Path) -> Result<()> {
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir)?;
        }
        // Write a new file, then rename it over the old one, so a crash cannot leave half a file.
        let temporary = path.with_extension("json.tmp");
        std::fs::write(&temporary, serde_json::to_vec(self)?)
            .with_context(|| format!("failed to write {}", temporary.display()))?;
        std::fs::rename(&temporary, path)
            .with_context(|| format!("failed to write {}", path.display()))
    }

    /// The period to sync when the user gives no start: from the end of the covered period, less
    /// `overlap`.
    pub fn resume_from(&self, overlap: TimeDelta) -> Option<DateTime<Utc>> {
        self.covered.map(|period| period.until - overlap)
    }

    /// Fails if syncing `[since, until)` would leave a gap next to the covered period, which
    /// the state cannot describe.
    pub fn check_period(&self, since: DateTime<Utc>, until: DateTime<Utc>) -> Result<()> {
        let Some(period) = self.covered else {
            return Ok(());
        };
        if since > period.until {
            bail!(
                "the data up to {} has been synced; to avoid a gap, start at or before then \
                 (or leave out --since)",
                period.until
            );
        }
        if until < period.from {
            bail!(
                "the data from {} on has been synced; to avoid a gap, end at or after then \
                 (or leave out --until)",
                period.from
            );
        }
        Ok(())
    }

    /// Whether a row has been written already.
    fn is_written(&self, stream: &str, key: &str, start: i64) -> bool {
        if let (Some(period), Some(floor)) = (self.covered, self.key_floor)
            && start < floor
            && period
                .from
                .timestamp_nanos_opt()
                .is_some_and(|from| start >= from)
        {
            return true;
        }
        self.keys
            .get(stream)
            .is_some_and(|keys| keys.contains_key(key))
    }

    /// Records that `[since, until)` is now covered, and forgets keys that later runs will not
    /// need: those of rows before `until - overlap`, where the next run starts.
    fn finish(&mut self, since: DateTime<Utc>, until: DateTime<Utc>, overlap: TimeDelta) {
        let covered = match self.covered {
            Some(old) if since <= old.until && until >= old.from => Period {
                from: old.from.min(since),
                until: old.until.max(until),
            },
            // Disjoint periods are refused by `check_period`.
            _ => Period { from: since, until },
        };
        self.covered = Some(covered);
        let floor = (covered.until - overlap)
            .timestamp_nanos_opt()
            .unwrap_or(i64::MIN);
        self.key_floor = Some(floor);
        for keys in self.keys.values_mut() {
            keys.retain(|_, start| *start >= floor);
        }
        self.keys.retain(|_, keys| !keys.is_empty());
    }
}

/// A buffered row, before it is written.
struct Pending {
    stream: String,
    key: String,
    row: Row,
}

/// A [`Sink`] that appends rows to Google Sheets.
pub struct SheetsSink<'a> {
    api: SheetsApi<'a>,
    state: State,
    state_file: PathBuf,
    /// Rows to write, by year and table.
    pending: BTreeMap<(i32, String), Vec<Pending>>,
    /// Streams with a failed query, and the start of the first failed query.
    failed: HashMap<String, i64>,
    /// Sheet titles and header rows, by spreadsheet ID, as far as they are known.
    titles: HashMap<String, BTreeSet<String>>,
    headers: HashMap<(String, String), Vec<String>>,
    /// Years whose spreadsheet was written to in this run.
    touched: BTreeSet<i32>,
    collectors: Vec<DataCollector>,
    rows_written: usize,
}

impl<'a> SheetsSink<'a> {
    #[cfg(test)]
    fn with_base(mut self, base: Url) -> Self {
        self.api.base = base;
        self
    }

    pub fn new(auth: &'a GoogleAuth, state: State, state_file: PathBuf) -> Result<Self> {
        Ok(Self {
            api: SheetsApi::new(auth)?,
            state,
            state_file,
            pending: BTreeMap::new(),
            failed: HashMap::new(),
            titles: HashMap::new(),
            headers: HashMap::new(),
            touched: BTreeSet::new(),
            collectors: Vec::new(),
            rows_written: 0,
        })
    }

    fn push(&mut self, stream: &str, key: String, table: String, row: Row) {
        if self.state.is_written(stream, &key, row.start) {
            return;
        }
        let year = table::year(row.start, &Local);
        self.pending
            .entry((year, table))
            .or_default()
            .push(Pending {
                stream: stream.to_owned(),
                key,
                row,
            });
    }

    /// Writes the data collector list to every spreadsheet of this run, and records the synced
    /// period. `until` is the end of the requested period; a failed query moves it back.
    pub async fn finish(
        mut self,
        since: DateTime<Utc>,
        until: DateTime<Utc>,
        overlap: TimeDelta,
    ) -> Result<()> {
        self.flush().await?;
        let rows = collector_rows(&self.collectors);
        for year in self.touched.clone() {
            let id = self.spreadsheet(year).await?;
            self.ensure_sheet(&id, COLLECTORS_TABLE).await?;
            self.api.replace(&id, COLLECTORS_TABLE, &rows).await?;
        }
        let first_failure = self.failed.values().min().copied();
        let until = match first_failure {
            Some(nanos) => until.min(DateTime::from_timestamp_nanos(nanos)),
            None => until,
        };
        if until > since {
            self.state.finish(since, until, overlap);
        }
        self.state.save(&self.state_file)?;
        eprintln!("Wrote {} new rows to Google Sheets.", self.rows_written);
        for (year, id) in &self.state.spreadsheets {
            if self.touched.contains(year) {
                eprintln!("  {year}: https://docs.google.com/spreadsheets/d/{id}");
            }
        }
        if first_failure.is_some() {
            eprintln!("Some queries failed; the next run fetches the data from {until} on again.");
        }
        Ok(())
    }

    /// The spreadsheet of `year`, created if there is none yet.
    async fn spreadsheet(&mut self, year: i32) -> Result<String> {
        if let Some(id) = self.state.spreadsheets.get(&year) {
            return Ok(id.clone());
        }
        let title = format!("Huawei Health {year}");
        let id = self.api.create(&title, COLLECTORS_TABLE).await?;
        eprintln!(
            "Created the spreadsheet \"{title}\": https://docs.google.com/spreadsheets/d/{id}"
        );
        self.titles
            .insert(id.clone(), BTreeSet::from([COLLECTORS_TABLE.to_owned()]));
        self.state.spreadsheets.insert(year, id.clone());
        self.state.save(&self.state_file)?;
        Ok(id)
    }

    async fn ensure_sheet(&mut self, id: &str, title: &str) -> Result<()> {
        if !self.titles.contains_key(id) {
            let titles = self.api.sheet_titles(id).await?;
            self.titles.insert(id.to_owned(), titles);
        }
        let titles = self.titles.get_mut(id).expect("inserted above");
        if !titles.contains(title) {
            self.api.add_sheet(id, title).await?;
            titles.insert(title.to_owned());
        }
        Ok(())
    }

    async fn write_table(&mut self, year: i32, table: &str, rows: Vec<Pending>) -> Result<()> {
        let id = self.spreadsheet(year).await?;
        self.ensure_sheet(&id, table).await?;
        let header_key = (id.clone(), table.to_owned());
        let mut header = match self.headers.remove(&header_key) {
            Some(header) => header,
            None => self.api.header(&id, table).await?,
        };
        let mut changed = false;
        for pending in &rows {
            changed |= table::extend_header(&mut header, &pending.row);
        }
        if changed {
            self.api.set_header(&id, table, &header).await?;
        }
        let values: Vec<Vec<Value>> = rows
            .iter()
            .map(|pending| table::layout(&header, &pending.row))
            .collect();
        self.headers.insert(header_key, header);
        for chunk in values.chunks(APPEND_CHUNK) {
            self.api.append(&id, table, chunk).await?;
        }
        self.rows_written += rows.len();
        self.touched.insert(year);
        for pending in rows {
            self.state
                .keys
                .entry(pending.stream)
                .or_default()
                .insert(pending.key, pending.row.start);
        }
        // Saved after every table, so that an interrupted run does not write rows twice.
        self.state.save(&self.state_file)
    }
}

impl Sink for SheetsSink<'_> {
    fn collectors(&mut self, collectors: &[DataCollector]) -> Result<()> {
        self.collectors = collectors.to_vec();
        Ok(())
    }

    fn sample_set(&mut self, set: &SampleSet) -> Result<()> {
        let id = &set.data_collector_id;
        for point in &set.sample_points {
            let key = format!("{}-{}", point.start_time, point.end_time);
            let row = table::sample_point_row(id, point, &Local);
            self.push(id, key, table::table_name(&point.data_type_name), row);
        }
        Ok(())
    }

    fn health_record(&mut self, collector_id: &str, record: &HealthRecord) -> Result<()> {
        let key = match &record.id {
            Some(id) => id.clone(),
            None => format!("{}-{}", record.start_time, record.end_time),
        };
        let row = table::health_record_row(collector_id, record, &Local);
        let table = table::table_name(&record.data_type_name);
        self.push(collector_id, key, table, row);
        Ok(())
    }

    fn activity_record(&mut self, record: &ActivityRecord) -> Result<()> {
        let row = table::activity_record_row(record, &Local);
        self.push(
            ACTIVITY_STREAM,
            record.id.clone(),
            ACTIVITY_TABLE.to_owned(),
            row,
        );
        Ok(())
    }

    fn failed(&mut self, stream: &str, start: DateTime<Utc>) {
        let nanos = start.timestamp_nanos_opt().unwrap_or(i64::MIN);
        let first = self.failed.entry(stream.to_owned()).or_insert(nanos);
        *first = (*first).min(nanos);
    }

    async fn flush(&mut self) -> Result<()> {
        for ((year, table), mut rows) in std::mem::take(&mut self.pending) {
            // Rows from a failed period are left for the next run, which fetches it again.
            rows.retain(|p| self.failed.get(&p.stream).is_none_or(|f| p.row.start < *f));
            // The API may return a row twice, e.g. in two pages; write it once.
            let mut seen = BTreeSet::new();
            rows.retain(|p| seen.insert((p.stream.clone(), p.key.clone())));
            rows.sort_by_key(|p| p.row.start);
            if !rows.is_empty() {
                self.write_table(year, &table, rows)
                    .await
                    .with_context(|| format!("failed to write the {table} sheet of {year}"))?;
            }
        }
        Ok(())
    }
}

fn collector_rows(collectors: &[DataCollector]) -> Vec<Vec<Value>> {
    let mut rows = vec![
        [
            "collector",
            "data_type",
            "collector_type",
            "device",
            "device_type",
            "app",
            "name",
        ]
        .map(Value::from)
        .to_vec(),
    ];
    for c in collectors {
        let device = c
            .device_info
            .as_ref()
            .map(|d| format!("{} {}", d.manufacturer, d.model_num));
        let device_type = c.device_info.as_ref().map(|d| d.dev_type.as_str());
        let cells = [
            c.collector_id.as_deref(),
            Some(c.collector_data_type.name.as_str()),
            Some(c.collector_type.as_str()),
            device.as_deref(),
            device_type,
            c.app_info.app_name.as_deref(),
            c.collector_name.as_deref().or(c.name.as_deref()),
        ];
        rows.push(
            cells
                .iter()
                .map(|cell| cell.map_or(Value::from(""), table::text))
                .collect(),
        );
    }
    rows
}

/// The few Google Sheets API calls the sync needs.
struct SheetsApi<'a> {
    http: reqwest::Client,
    auth: &'a GoogleAuth,
    base: Url,
}

impl<'a> SheetsApi<'a> {
    fn new(auth: &'a GoogleAuth) -> Result<Self> {
        Ok(Self {
            http: reqwest::Client::builder()
                .timeout(Duration::from_secs(120))
                .build()?,
            auth,
            base: Url::parse(SHEETS_API).expect("valid constant URL"),
        })
    }

    /// Creates a spreadsheet with one sheet; returns its ID.
    async fn create(&self, title: &str, first_sheet: &str) -> Result<String> {
        let body = json!({
            "properties": {"title": title},
            "sheets": [{"properties": {"title": first_sheet, "gridProperties": {"frozenRowCount": 1}}}],
        });
        let response = self
            .call(Method::POST, self.url(&[], &[])?, Some(&body))
            .await
            .context("failed to create a spreadsheet")?;
        response["spreadsheetId"]
            .as_str()
            .map(str::to_owned)
            .context("the created spreadsheet has no ID")
    }

    async fn sheet_titles(&self, id: &str) -> Result<BTreeSet<String>> {
        let url = self.url(&[id], &[("fields", "sheets.properties.title")])?;
        let response = self.call(Method::GET, url, None).await.with_context(|| {
            format!(
                "failed to open spreadsheet {id}; if it was deleted, remove it from the sync \
                 state file"
            )
        })?;
        Ok(response["sheets"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|sheet| sheet["properties"]["title"].as_str())
            .map(str::to_owned)
            .collect())
    }

    async fn add_sheet(&self, id: &str, title: &str) -> Result<()> {
        let body = json!({"requests": [{"addSheet": {"properties": {
            "title": title,
            "gridProperties": {"frozenRowCount": 1},
        }}}]});
        let url = self.url(&[&format!("{id}:batchUpdate")], &[])?;
        self.call(Method::POST, url, Some(&body)).await?;
        Ok(())
    }

    async fn header(&self, id: &str, sheet: &str) -> Result<Vec<String>> {
        let url = self.url(&[id, "values", &a1(sheet, "1:1")], &[])?;
        let response = self.call(Method::GET, url, None).await?;
        Ok(response["values"][0]
            .as_array()
            .into_iter()
            .flatten()
            .map(|cell| cell.as_str().unwrap_or_default().to_owned())
            .collect())
    }

    async fn set_header(&self, id: &str, sheet: &str, header: &[String]) -> Result<()> {
        let range = a1(sheet, "1:1");
        let url = self.url(&[id, "values", &range], &[("valueInputOption", "RAW")])?;
        let body = json!({"range": range, "values": [header]});
        self.call(Method::PUT, url, Some(&body)).await?;
        Ok(())
    }

    async fn append(&self, id: &str, sheet: &str, rows: &[Vec<Value>]) -> Result<()> {
        let range = a1(sheet, "A1");
        let url = self.url(
            &[id, "values", &format!("{range}:append")],
            &[
                // So that times become dates; text that looks like a formula is escaped.
                ("valueInputOption", "USER_ENTERED"),
                ("insertDataOption", "INSERT_ROWS"),
            ],
        )?;
        let body = json!({"range": range, "values": rows});
        self.call(Method::POST, url, Some(&body)).await?;
        Ok(())
    }

    /// Replaces a sheet's contents with `rows`.
    async fn replace(&self, id: &str, sheet: &str, rows: &[Vec<Value>]) -> Result<()> {
        let range = a1(sheet, "A:Z");
        let clear = self.url(&[id, "values", &format!("{range}:clear")], &[])?;
        self.call(Method::POST, clear, Some(&json!({}))).await?;
        let range = a1(sheet, "A1");
        let url = self.url(&[id, "values", &range], &[("valueInputOption", "RAW")])?;
        let body = json!({"range": range, "values": rows});
        self.call(Method::PUT, url, Some(&body)).await?;
        Ok(())
    }

    fn url(&self, segments: &[&str], query: &[(&str, &str)]) -> Result<Url> {
        url(&self.base, segments, query)
    }

    async fn call(&self, method: Method, url: Url, body: Option<&Value>) -> Result<Value> {
        let mut delay = Duration::from_secs(2);
        for attempt in 1..=ATTEMPTS {
            let token = self.auth.access_token().await?;
            let mut request = self
                .http
                .request(method.clone(), url.clone())
                .bearer_auth(token);
            if let Some(body) = body {
                request = request.json(body);
            }
            let result = request.send().await;
            let retry = match &result {
                Ok(response) => {
                    let status = response.status();
                    status == StatusCode::TOO_MANY_REQUESTS || status.is_server_error()
                }
                Err(error) => error.is_timeout() || error.is_connect(),
            };
            if retry && attempt < ATTEMPTS {
                eprintln!(
                    "  Google Sheets is busy; retrying in {}s ...",
                    delay.as_secs()
                );
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(Duration::from_secs(64));
                continue;
            }
            let response = result.context("Google Sheets request failed")?;
            let status = response.status();
            let text = response.text().await?;
            if !status.is_success() {
                bail!("Google Sheets answered HTTP {status}: {text}");
            }
            return if text.is_empty() {
                Ok(Value::Null)
            } else {
                serde_json::from_str(&text).context("unexpected Google Sheets response")
            };
        }
        unreachable!("the last attempt returns")
    }
}

/// A Sheets API URL, with each path segment percent-encoded.
fn url(base: &Url, segments: &[&str], query: &[(&str, &str)]) -> Result<Url> {
    let mut url = base.clone();
    url.path_segments_mut()
        .map_err(|()| anyhow::anyhow!("not a base URL"))?
        .extend(segments);
    if !query.is_empty() {
        url.query_pairs_mut().extend_pairs(query);
    }
    Ok(url)
}

/// A range in A1 notation, with the sheet name quoted.
fn a1(sheet: &str, range: &str) -> String {
    format!("'{}'!{range}", sheet.replace('\'', "''"))
}

/// The default sync state file, next to the HUAWEI ID token file.
pub fn default_state_file(huawei_token_file: &Path) -> PathBuf {
    huawei_token_file.with_file_name("sheets-state.json")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn utc(s: &str) -> DateTime<Utc> {
        s.parse().unwrap()
    }

    fn nanos(s: &str) -> i64 {
        utc(s).timestamp_nanos_opt().unwrap()
    }

    #[test]
    fn urls_quote_sheet_names() {
        let base = Url::parse(SHEETS_API).unwrap();
        let url = url(
            &base,
            &["abc", "values", &format!("{}:append", a1("it's", "A1"))],
            &[("valueInputOption", "RAW")],
        )
        .unwrap();
        assert_eq!(
            url.as_str(),
            "https://sheets.googleapis.com/v4/spreadsheets/abc/values/'it''s'!A1:append?valueInputOption=RAW"
        );
    }

    #[test]
    fn state_resumes_with_overlap_and_skips_written_rows() {
        let overlap = TimeDelta::days(2);
        let mut state = State::default();
        assert_eq!(state.resume_from(overlap), None);

        state
            .keys
            .entry("c1".into())
            .or_default()
            .insert("late".into(), nanos("2026-01-30T12:00:00Z"));
        state
            .keys
            .entry("c1".into())
            .or_default()
            .insert("old".into(), nanos("2026-01-05T00:00:00Z"));
        state.finish(
            utc("2026-01-01T00:00:00Z"),
            utc("2026-02-01T00:00:00Z"),
            overlap,
        );

        assert_eq!(
            state.resume_from(overlap),
            Some(utc("2026-01-30T00:00:00Z"))
        );
        // Before the overlap: written, known from the covered period alone.
        assert!(state.is_written("c2", "x", nanos("2026-01-10T00:00:00Z")));
        // In the overlap: only rows with a known key.
        assert!(state.is_written("c1", "late", nanos("2026-01-30T12:00:00Z")));
        assert!(!state.is_written("c1", "new", nanos("2026-01-30T13:00:00Z")));
        // Keys from before the overlap are no longer needed.
        assert!(!state.keys["c1"].contains_key("old"));
        // Outside the covered period: not written.
        assert!(!state.is_written("c1", "y", nanos("2025-12-31T00:00:00Z")));
    }

    #[test]
    fn covered_period_grows_and_gaps_are_refused() {
        let overlap = TimeDelta::days(2);
        let mut state = State::default();
        state.finish(
            utc("2026-02-01T00:00:00Z"),
            utc("2026-03-01T00:00:00Z"),
            overlap,
        );
        // A backfill extends the period at the front.
        state.finish(
            utc("2026-01-01T00:00:00Z"),
            utc("2026-02-01T00:00:00Z"),
            overlap,
        );
        assert_eq!(
            state.covered,
            Some(Period {
                from: utc("2026-01-01T00:00:00Z"),
                until: utc("2026-03-01T00:00:00Z"),
            })
        );
        let now = utc("2026-04-01T00:00:00Z");
        assert!(state.check_period(utc("2026-02-15T00:00:00Z"), now).is_ok());
        assert!(
            state
                .check_period(utc("2026-03-02T00:00:00Z"), now)
                .is_err()
        );
        let early = utc("2025-11-01T00:00:00Z");
        assert!(
            state
                .check_period(early, utc("2025-12-01T00:00:00Z"))
                .is_err()
        );
    }

    /// A minimal in-memory imitation of the Sheets API calls that `SheetsApi` makes.
    mod mock {
        use std::collections::BTreeMap;
        use std::sync::{Arc, Mutex};

        use serde_json::{Value, json};
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
        use tokio::net::TcpListener;

        /// Spreadsheet ID → (title, sheet title → rows).
        pub type Spreadsheets = BTreeMap<String, (String, BTreeMap<String, Vec<Value>>)>;

        #[derive(Clone, Default)]
        pub struct Mock(pub Arc<Mutex<Spreadsheets>>);

        impl Mock {
            /// Serves the mock; returns its base URL.
            pub async fn start(&self) -> url::Url {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let base = format!("http://{}/v4/spreadsheets", listener.local_addr().unwrap());
                let mock = self.clone();
                tokio::spawn(async move {
                    loop {
                        let (stream, _) = listener.accept().await.unwrap();
                        let mock = mock.clone();
                        tokio::spawn(async move {
                            let (read, mut write) = stream.into_split();
                            let mut read = BufReader::new(read);
                            let mut line = String::new();
                            read.read_line(&mut line).await.unwrap();
                            let mut length = 0;
                            loop {
                                let mut header = String::new();
                                read.read_line(&mut header).await.unwrap();
                                if header.trim().is_empty() {
                                    break;
                                }
                                let lower = header.to_ascii_lowercase();
                                if let Some(value) = lower.strip_prefix("content-length:") {
                                    length = value.trim().parse().unwrap();
                                }
                            }
                            let mut body = vec![0; length];
                            read.read_exact(&mut body).await.unwrap();
                            let body: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                            let mut parts = line.split_whitespace();
                            let method = parts.next().unwrap().to_owned();
                            let target = parts.next().unwrap().replace("%27", "'");
                            let reply = mock.handle(&method, &target, &body).to_string();
                            let response = format!(
                                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\
                                 Content-Length: {}\r\nConnection: close\r\n\r\n{reply}",
                                reply.len()
                            );
                            write.write_all(response.as_bytes()).await.unwrap();
                        });
                    }
                });
                url::Url::parse(&base).unwrap()
            }

            fn handle(&self, method: &str, target: &str, body: &Value) -> Value {
                let mut books = self.0.lock().unwrap();
                let path = target.split('?').next().unwrap();
                let path = path.strip_prefix("/v4/spreadsheets").unwrap();
                if path.is_empty() {
                    let id = format!("sheet{}", books.len() + 1);
                    let title = body["properties"]["title"].as_str().unwrap().to_owned();
                    let first = body["sheets"][0]["properties"]["title"].as_str().unwrap();
                    let sheets = BTreeMap::from([(first.to_owned(), Vec::new())]);
                    books.insert(id.clone(), (title, sheets));
                    return json!({"spreadsheetId": id});
                }
                let path = path.strip_prefix('/').unwrap();
                if let Some(id) = path.strip_suffix(":batchUpdate") {
                    let title = body["requests"][0]["addSheet"]["properties"]["title"]
                        .as_str()
                        .unwrap();
                    books
                        .get_mut(id)
                        .unwrap()
                        .1
                        .insert(title.to_owned(), Vec::new());
                    return json!({});
                }
                let (id, rest) = path.split_once('/').unwrap_or((path, ""));
                let sheets = &mut books.get_mut(id).unwrap().1;
                if rest.is_empty() {
                    let list: Vec<Value> = sheets
                        .keys()
                        .map(|t| json!({"properties": {"title": t}}))
                        .collect();
                    return json!({"sheets": list});
                }
                let range = rest.strip_prefix("values/").unwrap();
                let (sheet, cells) = range.rsplit_once('!').unwrap();
                let sheet = sheet.trim_matches('\'').replace("''", "'");
                let rows = sheets.get_mut(&sheet).unwrap();
                let values = body["values"].as_array().cloned().unwrap_or_default();
                match (method, cells) {
                    ("GET", "1:1") => json!({"values": rows.first().map(|r| vec![r.clone()])}),
                    ("PUT", "1:1") => {
                        if rows.is_empty() {
                            rows.push(Value::Null);
                        }
                        rows[0] = values[0].clone();
                        json!({})
                    }
                    ("PUT", "A1") => {
                        *rows = values;
                        json!({})
                    }
                    ("POST", "A1:append") => {
                        rows.extend(values);
                        json!({})
                    }
                    ("POST", "A:Z:clear") => {
                        rows.clear();
                        json!({})
                    }
                    other => panic!("unexpected request {other:?}"),
                }
            }
        }
    }

    fn sample_set(points: &[(&str, i64)], extra_field: bool) -> SampleSet {
        let points: Vec<Value> = points
            .iter()
            .map(|(start, steps)| {
                let start = nanos(start);
                let mut value = vec![json!({"fieldName": "steps_delta", "integerValue": steps})];
                if extra_field {
                    value.push(json!({"fieldName": "source", "stringValue": "=watch"}));
                }
                json!({
                    "dataTypeName": "com.huawei.continuous.steps.delta",
                    "startTime": start,
                    "endTime": start + 60_000_000_000_i64,
                    "value": value,
                })
            })
            .collect();
        serde_json::from_value(json!({"dataCollectorId": "c1", "samplePoints": points})).unwrap()
    }

    #[tokio::test]
    async fn sync_appends_only_new_rows_and_grows_the_header() {
        let dir = std::env::temp_dir().join(format!("hhk-sheets-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let token_file = dir.join("google-token.json");
        let token =
            json!({"access_token": "t", "expires_at": 9_999_999_999_i64, "refresh_token": "r"});
        std::fs::write(&token_file, token.to_string()).unwrap();
        let state_file = dir.join("state.json");
        let _ = std::fs::remove_file(&state_file);
        let auth = GoogleAuth::new("id".into(), "secret".into(), token_file).unwrap();
        let mock = mock::Mock::default();
        let base = mock.start().await;
        let overlap = TimeDelta::days(3);

        // First run.
        let (since, until) = (utc("2026-06-01T00:00:00Z"), utc("2026-06-10T00:00:00Z"));
        let mut sink =
            SheetsSink::new(&auth, State::load(&state_file).unwrap(), state_file.clone())
                .unwrap()
                .with_base(base.clone());
        sink.sample_set(&sample_set(
            &[("2026-06-02T10:00:00Z", 10), ("2026-06-09T10:00:00Z", 20)],
            false,
        ))
        .unwrap();
        sink.flush().await.unwrap();
        sink.finish(since, until, overlap).await.unwrap();

        // Second run, resuming with overlap: one row is old, one is new and has a new field.
        let state = State::load(&state_file).unwrap();
        let since = state.resume_from(overlap).unwrap();
        assert_eq!(since, utc("2026-06-07T00:00:00Z"));
        let mut sink = SheetsSink::new(&auth, state, state_file.clone())
            .unwrap()
            .with_base(base);
        sink.sample_set(&sample_set(
            &[("2026-06-09T10:00:00Z", 20), ("2026-06-11T10:00:00Z", 30)],
            true,
        ))
        .unwrap();
        sink.finish(since, utc("2026-06-12T00:00:00Z"), overlap)
            .await
            .unwrap();

        let books = mock.0.lock().unwrap();
        assert_eq!(books.len(), 1);
        let (title, sheets) = &books["sheet1"];
        assert_eq!(title, "Huawei Health 2026");
        let rows = &sheets["continuous.steps.delta"];
        assert_eq!(rows.len(), 4, "{rows:#?}");
        assert_eq!(
            rows[0],
            json!(["start", "end", "collector", "steps_delta", "source"])
        );
        assert_eq!(rows[1][3], json!(10));
        assert_eq!(rows[2][3], json!(20));
        assert_eq!(rows[3][3], json!(30));
        assert_eq!(rows[3][4], json!("'=watch"));
        assert_eq!(sheets[COLLECTORS_TABLE][0][0], json!("collector"));
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
