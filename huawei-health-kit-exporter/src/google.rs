// Copyright (c) 2026 Jan Holthuis <jan.holthuis@rub.de>
//
// This Source Code Form is subject to the terms of the Mozilla Public License, v. 2.0. If a copy
// of the MPL was not distributed with this file, You can obtain one at
// http://mozilla.org/MPL/2.0/.
//
// SPDX-License-Identifier: MPL-2.0

//! Signing in with a Google account, for writing to Google Sheets: the OAuth 2.0 flow for
//! desktop apps, with a loopback redirect.
//!
//! See <https://developers.google.com/identity/protocols/oauth2/native-app>. The only scope
//! requested is `drive.file`: access to the files this app creates, and to nothing else in the
//! user's Drive. It is not a sensitive scope, so the Google Cloud project can be published ("In
//! production") without verification; in "Testing", Google expires refresh tokens after 7 days.

use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail, ensure};
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;
use url::Url;

use crate::auth::{load_token, now, random_state, receive_redirect, save_token};

const AUTHORIZE_URL: &str = "https://accounts.google.com/o/oauth2/v2/auth";
const TOKEN_URL: &str = "https://oauth2.googleapis.com/token";
const SCOPE: &str = "https://www.googleapis.com/auth/drive.file";

/// Refresh the access token when it has less than this much time left.
const EXPIRY_MARGIN_SECS: i64 = 60;

/// The tokens kept between runs. Not `Debug`, so they cannot end up in logs by accident.
#[derive(Serialize, Deserialize)]
struct StoredToken {
    access_token: String,
    /// Unix time, in seconds, at which `access_token` expires.
    expires_at: i64,
    refresh_token: String,
}

#[derive(Deserialize)]
struct TokenResponse {
    access_token: String,
    expires_in: i64,
    refresh_token: Option<String>,
}

/// A Google OAuth client of type "Desktop app", and where its sign-in is kept.
pub struct GoogleAuth {
    http: reqwest::Client,
    client_id: String,
    client_secret: String,
    token_file: PathBuf,
}

impl GoogleAuth {
    pub fn new(client_id: String, client_secret: String, token_file: PathBuf) -> Result<Self> {
        Ok(Self {
            http: reqwest::Client::builder()
                .timeout(Duration::from_secs(30))
                .build()?,
            client_id,
            client_secret,
            token_file,
        })
    }

    /// Returns a valid access token, refreshing it or signing in again as needed.
    pub async fn access_token(&self) -> Result<String> {
        let Some(mut token) = load_token::<StoredToken>(&self.token_file)? else {
            eprintln!("No stored Google sign-in found; signing in.");
            return Ok(self.login().await?.access_token);
        };
        if token.expires_at - EXPIRY_MARGIN_SECS > now() {
            return Ok(token.access_token);
        }
        let refreshed = self
            .token_request(&[
                ("grant_type", "refresh_token"),
                ("refresh_token", token.refresh_token.as_str()),
            ])
            .await;
        match refreshed {
            Ok(response) => {
                token.access_token = response.access_token;
                token.expires_at = now() + response.expires_in;
                if let Some(refresh_token) = response.refresh_token {
                    token.refresh_token = refresh_token;
                }
                save_token(&self.token_file, &token)?;
                Ok(token.access_token)
            }
            Err(error) => {
                eprintln!("Could not refresh the Google sign-in ({error:#}); signing in again.");
                Ok(self.login().await?.access_token)
            }
        }
    }

    /// Signs the user in through the browser and stores the resulting tokens.
    async fn login(&self) -> Result<StoredToken> {
        // Google accepts any port on the loopback address for desktop clients.
        let listener = TcpListener::bind(("127.0.0.1", 0))
            .await
            .context("failed to listen on 127.0.0.1 for the Google redirect")?;
        let port = listener.local_addr()?.port();
        let redirect_uri = Url::parse(&format!("http://127.0.0.1:{port}/"))?;
        let state = random_state()?;
        let authorize_url = self.authorize_url(&redirect_uri, &state);
        let callback =
            receive_redirect(&listener, &redirect_uri, &authorize_url, "Google account").await?;

        let params: Vec<(String, String)> = callback.query_pairs().into_owned().collect();
        let param = |name: &str| {
            params
                .iter()
                .find(|(key, _)| key == name)
                .map(|(_, value)| value.as_str())
        };
        if let Some(error) = param("error") {
            bail!("Google sign-in failed: {error}");
        }
        ensure!(
            param("state") == Some(state.as_str()),
            "the redirect's state does not match this sign-in; start again"
        );
        let code = param("code").ok_or_else(|| {
            anyhow!("the redirect contains no authorization code (was access denied?)")
        })?;
        let response = self
            .token_request(&[
                ("grant_type", "authorization_code"),
                ("code", code),
                ("redirect_uri", redirect_uri.as_str()),
            ])
            .await?;
        let refresh_token = response.refresh_token.ok_or_else(|| {
            anyhow!("Google sent no refresh token, although offline access was requested")
        })?;
        let token = StoredToken {
            access_token: response.access_token,
            expires_at: now() + response.expires_in,
            refresh_token,
        };
        save_token(&self.token_file, &token)?;
        eprintln!(
            "Signed in to Google. Stored the sign-in in {}",
            self.token_file.display()
        );
        Ok(token)
    }

    fn authorize_url(&self, redirect_uri: &Url, state: &str) -> Url {
        let mut url = Url::parse(AUTHORIZE_URL).expect("valid constant URL");
        url.query_pairs_mut()
            .append_pair("response_type", "code")
            .append_pair("client_id", &self.client_id)
            .append_pair("redirect_uri", redirect_uri.as_str())
            .append_pair("scope", SCOPE)
            // Without these, a repeated sign-in returns no refresh token.
            .append_pair("access_type", "offline")
            .append_pair("prompt", "consent")
            .append_pair("state", state);
        url
    }

    async fn token_request(&self, params: &[(&str, &str)]) -> Result<TokenResponse> {
        let mut form = vec![
            ("client_id", self.client_id.as_str()),
            ("client_secret", self.client_secret.as_str()),
        ];
        form.extend_from_slice(params);
        let response = self
            .http
            .post(TOKEN_URL)
            .form(&form)
            .send()
            .await
            .context("Google token request failed")?;
        let status = response.status();
        let body = response.text().await?;
        if !status.is_success() {
            // Error bodies carry an error code and description, never a token.
            bail!("Google token request failed with HTTP {status}: {body}");
        }
        serde_json::from_str(&body).context("unexpected Google token response")
    }
}

/// The default Google token file, next to the HUAWEI ID one.
pub fn default_token_file(huawei_token_file: &Path) -> PathBuf {
    huawei_token_file.with_file_name("google-token.json")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn authorize_url_requests_only_drive_file_and_offline_access() {
        let auth = GoogleAuth::new("id".into(), "secret".into(), "t.json".into()).unwrap();
        let redirect = Url::parse("http://127.0.0.1:1234/").unwrap();
        let url = auth.authorize_url(&redirect, "abc");
        let params: std::collections::HashMap<_, _> = url.query_pairs().into_owned().collect();
        assert_eq!(params["scope"], SCOPE);
        assert_eq!(params["access_type"], "offline");
        assert_eq!(params["redirect_uri"], "http://127.0.0.1:1234/");
        assert!(!url.as_str().contains("secret"));
    }
}
