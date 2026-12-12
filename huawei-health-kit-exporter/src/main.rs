// Copyright (c) 2026 Jan Holthuis <jan.holthuis@rub.de>
//
// This Source Code Form is subject to the terms of the Mozilla Public License, v. 2.0. If a copy
// of the MPL was not distributed with this file, You can obtain one at
// http://mozilla.org/MPL/2.0/.
//
// SPDX-License-Identifier: MPL-2.0

//! Signs in with a HUAWEI ID and exports the user's Huawei Health data as JSON files, or syncs it
//! into Google Sheets.
//!
//! Configuration comes from the environment, or from a `.env` file:
//!
//! - `CLIENT_ID`, `CLIENT_SECRET`: the app's OAuth 2.0 client ID and secret from HUAWEI
//!   Developers (AppGallery Connect).
//! - `REDIRECT_URI` (optional, default `http://localhost:8080/callback`): must be one of the
//!   app's configured redirect URLs. For `http://localhost` and loopback addresses, the exporter
//!   receives the redirect itself; for any other URL, it asks you to paste the URL the browser
//!   ends up on.
//! - `SCOPES` (optional): the scopes to request, separated by spaces or commas. By default, every
//!   Health Kit read scope; the app must be approved for the scopes it requests.
//! - `GOOGLE_CLIENT_ID`, `GOOGLE_CLIENT_SECRET` (for `sync-sheets` only): a Google OAuth client
//!   of type "Desktop app".

mod auth;
mod export;
mod google;
mod sheets;
mod table;

use std::path::PathBuf;

use anyhow::{Context, Result, bail};
use chrono::{DateTime, NaiveDate, TimeDelta, Utc};
use clap::{Parser, Subcommand};
use huawei_health_kit::data_types;
use url::Url;

use crate::auth::{OAuthClient, Session};

const DEFAULT_REDIRECT_URI: &str = "http://localhost:8080/callback";

/// The scope for activity (exercise) records. The data type pages, which `READ_SCOPES` comes
/// from, list it on the exercise record overview rather than with a data type.
const ACTIVITY_RECORD_SCOPE: &str = "https://www.huawei.com/healthkit/activityrecord.read";

#[derive(Parser)]
#[command(version, about)]
struct Cli {
    /// The `.env` file to read. By default, `.env` in the current directory or a parent
    /// directory, if there is one. Variables already set in the environment take precedence.
    #[arg(long, global = true)]
    env_file: Option<PathBuf>,

    /// Where to keep the sign-in (the refresh token). By default, in your config directory.
    #[arg(long, global = true)]
    token_file: Option<PathBuf>,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Sign in with a HUAWEI ID in the browser, and store the sign-in for later exports.
    Login,
    /// Download health data into a directory of JSON files. Signs in first if needed.
    Export(ExportArgs),
    /// Append new data to Google Sheets: one spreadsheet per year, one sheet per data type.
    /// Continues where the last sync ended. Signs in to Huawei and Google first if needed.
    SyncSheets(SyncArgs),
    /// Show whether the user has enabled Health Kit in the Huawei Health app, and which scopes
    /// they granted this app. Use it when the API answers 403.
    Status,
}

#[derive(clap::Args)]
struct ExportArgs {
    /// Start of the period: a date (`2026-01-31`, midnight UTC) or an RFC 3339 time.
    /// Default: 30 days before `--until`.
    #[arg(long, value_parser = parse_time)]
    since: Option<DateTime<Utc>>,

    /// End of the period, as for `--since`. Default: now.
    #[arg(long, value_parser = parse_time)]
    until: Option<DateTime<Utc>>,

    /// The directory to write the JSON files to.
    #[arg(long, default_value = "export")]
    out: PathBuf,

    /// Only export this data type, e.g. `com.huawei.continuous.steps.delta`. Repeat for more.
    /// Activity records are only exported without this option.
    #[arg(long = "data-type", value_name = "NAME")]
    data_types: Vec<String>,
}

#[derive(clap::Args)]
struct SyncArgs {
    /// Start of the period, as for `export`. Default: where the last sync ended, less
    /// `--overlap`; for the first sync, 30 days before `--until`. Use an earlier date to add
    /// older data.
    #[arg(long, value_parser = parse_time)]
    since: Option<DateTime<Utc>>,

    /// End of the period, as for `export`. Default: now.
    #[arg(long, value_parser = parse_time)]
    until: Option<DateTime<Utc>>,

    /// How many days before the end of the last sync to start, to pick up data the watch
    /// uploaded late. Rows that were already written are skipped.
    #[arg(long, default_value_t = 3, value_name = "DAYS")]
    overlap: u32,

    /// Where to keep the Google sign-in. By default, next to the HUAWEI ID sign-in.
    #[arg(long)]
    google_token_file: Option<PathBuf>,

    /// Where to keep track of what was synced and to which spreadsheets. By default, next to
    /// the HUAWEI ID sign-in.
    #[arg(long)]
    state_file: Option<PathBuf>,
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    match &cli.env_file {
        Some(path) => dotenvy::from_path(path)
            .with_context(|| format!("failed to read {}", path.display()))?,
        None => match dotenvy::dotenv() {
            Ok(_) => {}
            Err(error) if error.not_found() => {}
            Err(error) => return Err(error).context("failed to read .env"),
        },
    }

    let token_file = match cli.token_file {
        Some(path) => path,
        None => auth::default_token_file()?,
    };
    let oauth = OAuthClient::new(
        required_var("CLIENT_ID")?,
        required_var("CLIENT_SECRET")?,
        redirect_uri()?,
        scopes(),
    )?;

    match cli.command {
        Command::Login => {
            oauth.login(&token_file).await?;
        }
        Command::Status => {
            let app_id = oauth.client_id().to_owned();
            status(&Session::new(oauth, token_file), &app_id).await?;
        }
        Command::Export(args) => {
            let until = args.until.unwrap_or_else(Utc::now);
            let since = args.since.unwrap_or(until - TimeDelta::days(30));
            if since >= until {
                bail!("--since ({since}) must be before --until ({until})");
            }
            let session = Session::new(oauth, token_file);
            let options = export::Options {
                since,
                until,
                data_types: &args.data_types,
            };
            let mut sink = export::JsonDir::create(&args.out)?;
            export::export(&session, &options, &mut sink).await?;
            eprintln!("Wrote the files to {}.", args.out.display());
        }
        Command::SyncSheets(args) => {
            let google = google::GoogleAuth::new(
                required_var("GOOGLE_CLIENT_ID")?,
                required_var("GOOGLE_CLIENT_SECRET")?,
                args.google_token_file
                    .unwrap_or_else(|| google::default_token_file(&token_file)),
            )?;
            let state_file = args
                .state_file
                .unwrap_or_else(|| sheets::default_state_file(&token_file));
            let state = sheets::State::load(&state_file)?;
            let overlap = TimeDelta::days(args.overlap.into());
            let until = args.until.unwrap_or_else(Utc::now);
            let since = args
                .since
                .or_else(|| state.resume_from(overlap))
                .unwrap_or(until - TimeDelta::days(30));
            if since >= until {
                bail!("--since ({since}) must be before --until ({until})");
            }
            state.check_period(since, until)?;
            eprintln!("Syncing {since} to {until}.");
            // Sign in to Google before the download, rather than after it.
            google.access_token().await?;

            let session = Session::new(oauth, token_file);
            let options = export::Options {
                since,
                until,
                data_types: &[],
            };
            let mut sink = sheets::SheetsSink::new(&google, state, state_file)?;
            export::export(&session, &options, &mut sink).await?;
            sink.finish(since, until, overlap).await?;
        }
    }
    Ok(())
}

/// Prints the two authorizations Health Kit checks: the user's consent in the Huawei Health app,
/// and the scopes granted to this app. Read-only.
async fn status(session: &Session, app_id: &str) -> Result<()> {
    match session.token_info().await {
        Ok(info) => {
            println!(
                "Access token: client ID {}, valid for {} more seconds",
                info.client_id, info.expire_in
            );
            let scope = info.scope.unwrap_or_default();
            println!("Access token scopes:");
            for scope in scope.split_whitespace() {
                println!("  {scope}");
            }
        }
        Err(error) => println!("Access token: query failed: {error:#}"),
    }
    let client = session.client().await?;
    match client
        .get_privacy_records(None::<&str>, None::<&str>, None::<&str>)
        .await
    {
        Ok(records) => {
            for record in records {
                let meaning = match record.opinion {
                    1 => "authorized: the Huawei Health app shares data with Health Kit",
                    2 => "NOT authorized: enable Health Kit data sharing in the Huawei Health app",
                    3 => "not a Huawei Health app user: sign in to the Huawei Health app first",
                    _ => "unknown",
                };
                println!("Huawei Health app: {} ({meaning})", record.opinion);
            }
        }
        Err(error) => println!("Huawei Health app authorization: query failed: {error}"),
    }
    // For an app created in AppGallery Connect, the OAuth client ID is the app ID.
    match client
        .get_consents(app_id, "en-us", None::<&str>, None::<&str>, None::<&str>)
        .await
    {
        Ok(consents) => println!(
            "Scopes granted to app {app_id}:\n{}",
            serde_json::to_string_pretty(&consents)?
        ),
        Err(error) => println!("Scopes granted to app {app_id}: query failed: {error}"),
    }
    Ok(())
}

fn required_var(name: &str) -> Result<String> {
    match std::env::var(name) {
        Ok(value) if !value.is_empty() => Ok(value),
        _ => bail!("{name} is not set; set it in the environment or in .env"),
    }
}

fn redirect_uri() -> Result<Url> {
    let value = std::env::var("REDIRECT_URI").unwrap_or_else(|_| DEFAULT_REDIRECT_URI.to_owned());
    Url::parse(&value).with_context(|| format!("REDIRECT_URI is not a URL: {value}"))
}

fn scopes() -> Vec<String> {
    match std::env::var("SCOPES") {
        Ok(value) if !value.trim().is_empty() => value
            .split(|c: char| c == ',' || c.is_whitespace())
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect(),
        _ => data_types::READ_SCOPES
            .iter()
            .copied()
            .chain([ACTIVITY_RECORD_SCOPE])
            .map(str::to_owned)
            .collect(),
    }
}

fn parse_time(value: &str) -> Result<DateTime<Utc>, String> {
    if let Ok(date) = NaiveDate::parse_from_str(value, "%Y-%m-%d") {
        return Ok(date
            .and_hms_opt(0, 0, 0)
            .expect("midnight exists")
            .and_utc());
    }
    DateTime::parse_from_rfc3339(value)
        .map(|time| time.with_timezone(&Utc))
        .map_err(|_| format!("expected a date (2026-01-31) or an RFC 3339 time, got {value:?}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_dates_and_times() {
        assert_eq!(
            parse_time("2026-01-31").unwrap().to_rfc3339(),
            "2026-01-31T00:00:00+00:00"
        );
        assert_eq!(
            parse_time("2026-01-31T12:00:00+01:00")
                .unwrap()
                .to_rfc3339(),
            "2026-01-31T11:00:00+00:00"
        );
        assert!(parse_time("31.01.2026").is_err());
    }

    #[test]
    fn cli_is_valid() {
        use clap::CommandFactory;
        Cli::command().debug_assert();
    }
}
