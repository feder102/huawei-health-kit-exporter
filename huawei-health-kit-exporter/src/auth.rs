// Copyright (c) 2026 Jan Holthuis <jan.holthuis@rub.de>
//
// This Source Code Form is subject to the terms of the Mozilla Public License, v. 2.0. If a copy
// of the MPL was not distributed with this file, You can obtain one at
// http://mozilla.org/MPL/2.0/.
//
// SPDX-License-Identifier: MPL-2.0

//! Signing in with a HUAWEI ID: the OAuth 2.0 authorization code flow of Account Kit.
//!
//! See <https://developer.huawei.com/consumer/en/doc/HMSCore-Guides/open-platform-oauth-0000001053629189>.
//! The user grants access once in the browser. The refresh token from that grant (valid for 180
//! days) is stored in a token file, and later runs use it to get new access tokens (valid for 60
//! minutes) without the browser.

use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail, ensure};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use url::Url;

const AUTHORIZE_URL: &str = "https://oauth-login.cloud.huawei.com/oauth2/v3/authorize";
const TOKEN_URL: &str = "https://oauth-login.cloud.huawei.com/oauth2/v3/token";
const TOKEN_INFO_URL: &str = "https://oauth-api.cloud.huawei.com/rest.php?nsp_fmt=JSON&nsp_svc=huawei.oauth2.user.getTokenInfo";

/// An authorization code expires 5 minutes after it is issued, so waiting longer is pointless.
const LOGIN_TIMEOUT: Duration = Duration::from_secs(5 * 60);

/// Refresh the access token when it has less than this much time left.
const EXPIRY_MARGIN_SECS: i64 = 60;

/// The OAuth client: the app's credentials as registered with HUAWEI Developers.
pub struct OAuthClient {
    http: reqwest::Client,
    client_id: String,
    client_secret: String,
    redirect_uri: Url,
    scopes: Vec<String>,
}

/// The tokens kept between runs. Not `Debug`, so they cannot end up in logs by accident.
#[derive(Serialize, Deserialize)]
pub struct StoredToken {
    access_token: String,
    /// Unix time, in seconds, at which `access_token` expires.
    expires_at: i64,
    refresh_token: String,
    /// The scopes the user granted, space-separated.
    scope: String,
}

/// What Account Kit reports about an access token.
#[derive(Debug, Deserialize)]
pub struct TokenInfo {
    pub client_id: String,
    pub scope: Option<String>,
    pub expire_in: i64,
}

#[derive(Deserialize)]
struct TokenResponse {
    access_token: String,
    expires_in: i64,
    refresh_token: Option<String>,
    scope: Option<String>,
}

impl OAuthClient {
    pub fn new(
        client_id: String,
        client_secret: String,
        redirect_uri: Url,
        scopes: Vec<String>,
    ) -> Result<Self> {
        Ok(Self {
            http: reqwest::Client::builder()
                .timeout(Duration::from_secs(30))
                .build()?,
            client_id,
            client_secret,
            redirect_uri,
            scopes,
        })
    }

    pub fn client_id(&self) -> &str {
        &self.client_id
    }

    /// Returns a valid access token, refreshing it or signing in again as needed.
    pub async fn access_token(&self, token_file: &Path) -> Result<String> {
        let Some(mut token) = load_token::<StoredToken>(token_file)? else {
            eprintln!("No stored sign-in found; signing in.");
            return Ok(self.login(token_file).await?.access_token);
        };
        if token.expires_at - EXPIRY_MARGIN_SECS > now() {
            return Ok(token.access_token);
        }
        match self.refresh(&token.refresh_token).await {
            Ok(response) => {
                token.access_token = response.access_token;
                token.expires_at = now() + response.expires_in;
                if let Some(refresh_token) = response.refresh_token {
                    token.refresh_token = refresh_token;
                }
                if let Some(scope) = response.scope {
                    token.scope = scope;
                }
                save_token(token_file, &token)?;
                Ok(token.access_token)
            }
            Err(error) => {
                eprintln!("Could not refresh the stored sign-in ({error:#}); signing in again.");
                Ok(self.login(token_file).await?.access_token)
            }
        }
    }

    /// Signs the user in through the browser and stores the resulting tokens.
    pub async fn login(&self, token_file: &Path) -> Result<StoredToken> {
        let state = random_state()?;
        let url = self.authorize_url(&state);
        let callback = if is_loopback(&self.redirect_uri) {
            self.wait_for_callback(&url).await?
        } else {
            self.ask_for_callback(&url).await?
        };

        let params: Vec<(String, String)> = callback.query_pairs().into_owned().collect();
        let param = |name: &str| {
            params
                .iter()
                .find(|(key, _)| key == name)
                .map(|(_, value)| value.as_str())
        };
        if let Some(error) = param("error") {
            let description = param("error_description").unwrap_or("");
            bail!("sign-in failed: error {error} {description}");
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
                ("redirect_uri", self.redirect_uri.as_str()),
            ])
            .await?;
        let refresh_token = response.refresh_token.ok_or_else(|| {
            anyhow!("the token response contains no refresh token, although offline access was requested")
        })?;
        let token = StoredToken {
            access_token: response.access_token,
            expires_at: now() + response.expires_in,
            refresh_token,
            scope: response.scope.unwrap_or_default(),
        };
        save_token(token_file, &token)?;
        eprintln!(
            "Signed in. Granted scopes: {}\nStored the sign-in in {}",
            token.scope,
            token_file.display()
        );
        Ok(token)
    }

    fn authorize_url(&self, state: &str) -> Url {
        let mut scope = vec!["openid".to_owned()];
        scope.extend(self.scopes.iter().cloned());
        let mut url = Url::parse(AUTHORIZE_URL).expect("valid constant URL");
        url.query_pairs_mut()
            .append_pair("response_type", "code")
            // Without `offline`, the response contains no refresh token.
            .append_pair("access_type", "offline")
            .append_pair("client_id", &self.client_id)
            .append_pair("redirect_uri", self.redirect_uri.as_str())
            .append_pair("scope", &scope.join(" "))
            .append_pair("state", state);
        url
    }

    /// Serves the loopback redirect URI until the browser is redirected to it.
    async fn wait_for_callback(&self, authorize_url: &Url) -> Result<Url> {
        let host = self.redirect_uri.host_str().unwrap_or("localhost");
        let port = self
            .redirect_uri
            .port_or_known_default()
            .context("the redirect URI has no port")?;
        let listener = TcpListener::bind((host, port))
            .await
            .with_context(|| format!("failed to listen on {host}:{port} for the redirect"))?;
        receive_redirect(&listener, &self.redirect_uri, authorize_url, "HUAWEI ID").await
    }

    /// For a redirect URI this program cannot serve: the user copies the URL they end up on.
    async fn ask_for_callback(&self, authorize_url: &Url) -> Result<Url> {
        eprintln!("Open this URL to sign in with your HUAWEI ID:\n\n  {authorize_url}\n");
        if open::that(authorize_url.as_str()).is_err() {
            eprintln!("(Could not open a browser; open the URL yourself.)");
        }
        eprintln!(
            "After you grant access, the browser goes to {}.\n\
             Paste the full URL from the address bar here (the page itself may fail to load):",
            self.redirect_uri
        );
        let mut line = String::new();
        BufReader::new(tokio::io::stdin())
            .read_line(&mut line)
            .await?;
        Url::parse(line.trim()).context("that is not a URL")
    }

    /// Asks Account Kit what an access token carries: its client ID, scopes and remaining
    /// lifetime. The user identifiers in the response are dropped.
    pub async fn token_info(&self, access_token: &str) -> Result<TokenInfo> {
        let response = self
            .http
            .post(TOKEN_INFO_URL)
            .form(&[("access_token", access_token)])
            .send()
            .await
            .context("token info request failed")?;
        let status = response.status();
        let body = response.text().await?;
        if !status.is_success() {
            bail!("token info request failed with HTTP {status}: {body}");
        }
        serde_json::from_str(&body)
            .with_context(|| format!("unexpected token info response: {body}"))
    }

    async fn refresh(&self, refresh_token: &str) -> Result<TokenResponse> {
        self.token_request(&[
            ("grant_type", "refresh_token"),
            ("refresh_token", refresh_token),
        ])
        .await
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
            .context("token request failed")?;
        let status = response.status();
        let body = response.text().await?;
        if !status.is_success() {
            // Error bodies carry an error code and description, never a token.
            bail!("token request failed with HTTP {status}: {body}");
        }
        // The server answers with `Content-Type: text/html`, so the JSON is parsed by hand.
        serde_json::from_str(&body).context("unexpected token response")
    }
}

/// Opens `authorize_url` in the browser and serves `redirect_uri` on `listener` until the browser
/// is redirected to it. Returns the URL of the redirect, with its query parameters.
pub(crate) async fn receive_redirect(
    listener: &TcpListener,
    redirect_uri: &Url,
    authorize_url: &Url,
    account: &str,
) -> Result<Url> {
    eprintln!("Open this URL to sign in with your {account}:\n\n  {authorize_url}\n");
    if open::that(authorize_url.as_str()).is_err() {
        eprintln!("(Could not open a browser; open the URL yourself.)");
    }
    eprintln!("Waiting for the redirect to {redirect_uri} ...");

    tokio::time::timeout(LOGIN_TIMEOUT, async {
        loop {
            let (stream, _) = listener.accept().await?;
            let (read, mut write) = stream.into_split();
            let mut request_line = String::new();
            BufReader::new(read).read_line(&mut request_line).await?;
            // "GET /callback?code=...&state=... HTTP/1.1"
            let target = request_line.split_whitespace().nth(1).unwrap_or("/");
            let url = redirect_uri.join(target)?;
            if url.path() != redirect_uri.path() {
                // Not the redirect, e.g. the browser asking for /favicon.ico.
                write
                    .write_all(
                        b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    )
                    .await?;
                continue;
            }
            let body = "<!DOCTYPE html><title>Huawei Health Kit exporter</title>\
                <p>The exporter received the redirect. Return to the terminal to see whether \
                the sign-in worked; you can close this window.</p>";
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\n\
                 Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            write.write_all(response.as_bytes()).await?;
            return Ok(url);
        }
    })
    .await
    .map_err(|_| {
        anyhow!(
            "no redirect within {} minutes",
            LOGIN_TIMEOUT.as_secs() / 60
        )
    })?
}

/// Signed-in access to the API: hands out clients with a current access token.
pub struct Session {
    oauth: OAuthClient,
    token_file: PathBuf,
}

impl Session {
    pub fn new(oauth: OAuthClient, token_file: PathBuf) -> Self {
        Self { oauth, token_file }
    }

    /// What Account Kit reports about the current access token.
    pub async fn token_info(&self) -> Result<TokenInfo> {
        let token = self.oauth.access_token(&self.token_file).await?;
        self.oauth.token_info(&token).await
    }

    /// Returns a client whose access token is valid for at least another minute. Signs in if
    /// there is no stored sign-in or it cannot be refreshed.
    pub async fn client(&self) -> Result<huawei_health_kit::HttpClient> {
        let token = self.oauth.access_token(&self.token_file).await?;
        Ok(huawei_health_kit::HttpClient::new()
            .with_api_key(token)
            // Recommended by Huawei, for routing.
            .with_header("x-client-id", self.oauth.client_id()))
    }
}

/// The default token file: in the user's config directory, outside any project tree.
pub fn default_token_file() -> Result<PathBuf> {
    let dir = dirs::config_dir().context("no config directory; pass --token-file")?;
    Ok(dir.join("huawei-health-kit-exporter").join("token.json"))
}

pub(crate) fn load_token<T: serde::de::DeserializeOwned>(path: &Path) -> Result<Option<T>> {
    match std::fs::read_to_string(path) {
        Ok(content) => serde_json::from_str(&content)
            .map(Some)
            .with_context(|| format!("failed to parse the token file {}", path.display())),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => {
            Err(error).with_context(|| format!("failed to read the token file {}", path.display()))
        }
    }
}

/// Writes a token file, readable only by the current user: it grants access to health data.
pub(crate) fn save_token(path: &Path, token: &impl Serialize) -> Result<()> {
    use std::io::Write;

    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir)?;
    }
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options
        .open(path)
        .with_context(|| format!("failed to write the token file {}", path.display()))?;
    #[cfg(unix)]
    {
        // `mode` only applies when the file is created; tighten an existing file too.
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
    }
    file.write_all(serde_json::to_string_pretty(token)?.as_bytes())?;
    Ok(())
}

/// A random `state`, to tie the redirect to this sign-in. Huawei allows `[0-9a-zA-Z:/.]` only.
pub(crate) fn random_state() -> Result<String> {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes).map_err(|e| anyhow!("no random numbers available: {e}"))?;
    Ok(bytes.iter().map(|b| format!("{b:02x}")).collect())
}

fn is_loopback(url: &Url) -> bool {
    url.scheme() == "http"
        && match url.host() {
            Some(url::Host::Domain(domain)) => domain == "localhost",
            Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
            Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
            None => false,
        }
}

pub(crate) fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn state_matches_huawei_pattern() {
        let state = random_state().unwrap();
        assert_eq!(state.len(), 32);
        assert!(state.chars().all(|c| c.is_ascii_alphanumeric()));
    }

    #[test]
    fn loopback_detection() {
        assert!(is_loopback(
            &Url::parse("http://localhost:8080/callback").unwrap()
        ));
        assert!(is_loopback(
            &Url::parse("http://127.0.0.1:8080/cb").unwrap()
        ));
        assert!(is_loopback(&Url::parse("http://[::1]:8080/cb").unwrap()));
        assert!(!is_loopback(&Url::parse("https://localhost/cb").unwrap()));
        assert!(!is_loopback(&Url::parse("https://example.com/cb").unwrap()));
    }

    #[test]
    fn authorize_url_requests_offline_access_and_openid() {
        let client = OAuthClient::new(
            "123".into(),
            "secret".into(),
            Url::parse("http://localhost:8080/callback").unwrap(),
            vec!["https://www.huawei.com/healthkit/step.read".into()],
        )
        .unwrap();
        let url = client.authorize_url("abc");
        let params: std::collections::HashMap<_, _> = url.query_pairs().into_owned().collect();
        assert_eq!(params["response_type"], "code");
        assert_eq!(params["access_type"], "offline");
        assert_eq!(params["client_id"], "123");
        assert_eq!(params["redirect_uri"], "http://localhost:8080/callback");
        assert_eq!(
            params["scope"],
            "openid https://www.huawei.com/healthkit/step.read"
        );
        assert_eq!(params["state"], "abc");
        assert!(!url.as_str().contains("secret"));
    }
}
