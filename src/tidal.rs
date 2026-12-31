use base64::{Engine as _, engine::general_purpose::STANDARD as B64};
use futures_util::stream::{self, StreamExt};
use rand::seq::SliceRandom;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{HashMap, HashSet},
    path::PathBuf,
    sync::{Arc, Mutex, atomic::{AtomicBool, Ordering}},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

/// Parses `GET users/{uid}/favorites/ids` → set of liked track IDs.
/// Returns `None` when the response has no recognizable track list.
pub fn parse_favorite_track_ids(v: &Value) -> Option<HashSet<String>> {
    let arr = ["TRACK", "TRACKS", "track", "tracks"]
        .iter()
        .find_map(|k| v.get(*k).and_then(Value::as_array))?;
    Some(
        arr.iter()
            .filter_map(|id| match id {
                Value::Number(n) => Some(n.to_string()),
                Value::String(s) if !s.trim().is_empty() => Some(s.trim().to_string()),
                _ => None,
            })
            .collect(),
    )
}

pub const CLIENT_ID: &str = "fX2JxdmntZWK0ixT";
pub const CLIENT_SECRET: &str = "1Nn9AfDAjxrgJFJbKNWLeAyKGVGmINuXPPLHVXAvxAg=";
const API_V1: &str = "https://api.tidal.com/v1";
const API_V2: &str = "https://api.tidal.com/v2";
const AUTH_DEVICE_URL: &str = "https://auth.tidal.com/v1/oauth2/device_authorization";
const AUTH_TOKEN_URL: &str = "https://auth.tidal.com/v1/oauth2/token";
const CLIENT_VERSION: &str = "2024.10.1";
const USER_AGENT: &str = "TIDAL_ANDROID/1039 okhttp/3.14.9";
const MAX_COLLECTION_TRACKS: usize = 10_000;
const FAV_CACHE_TTL: Duration = Duration::from_secs(600);
const STREAM_CACHE_TTL: Duration = Duration::from_secs(900);
const STREAM_CACHE_MAX: usize = 64;

fn parse_retry_after_secs(val: Option<&str>) -> Option<u64> {
    val?.trim().parse::<u64>().ok()
}

fn effective_page_step(requested_limit: usize, returned_limit: Option<usize>, items_len: usize) -> usize {
    returned_limit
        .filter(|&n| n > 0 && n <= requested_limit)
        .unwrap_or_else(|| {
            if items_len > 0 {
                items_len.min(requested_limit)
            } else {
                requested_limit
            }
        })
        .max(1)
}

fn plan_remaining_offsets(total: usize, step: usize, max_items: usize) -> Vec<usize> {
    let step = step.max(1);
    let end = total.min(max_items);
    if end <= step {
        return Vec::new();
    }
    (step..end).step_by(step).collect()
}

pub fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct SessionData {
    pub access_token: String,
    pub refresh_token: String,
    pub token_type: String,
    pub expiry_unix: u64,
    pub session_id: String,
    pub user_id: String,
    pub country_code: String,
    pub username: String,
}

impl SessionData {
    pub fn is_logged_in(&self) -> bool {
        !self.access_token.is_empty() && !self.refresh_token.is_empty() && !self.user_id.is_empty()
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Track {
    #[serde(default = "default_track_kind")]
    pub kind: String,
    #[serde(rename = "ID")]
    pub id: String,
    #[serde(rename = "Title")]
    pub title: String,
    #[serde(rename = "Author")]
    pub author: String,
    #[serde(rename = "Album")]
    pub album: String,
    #[serde(rename = "AlbumID", default)]
    pub album_id: String,
    #[serde(rename = "Art")]
    pub art: String,
    #[serde(rename = "Thumb", default)]
    pub thumb: String,
    #[serde(rename = "Url")]
    pub url: String,
    #[serde(rename = "Duration")]
    pub duration: f64,
    #[serde(rename = "Updated", skip_serializing_if = "Option::is_none")]
    pub updated: Option<i64>,
}

fn default_track_kind() -> String {
    "track".into()
}

impl Track {
    pub fn empty() -> Self {
        Self {
            kind: "track".into(),
            ..Default::default()
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct CollectionItem {
    pub kind: String,
    #[serde(rename = "ID")]
    pub id: String,
    #[serde(rename = "Title")]
    pub title: String,
    #[serde(rename = "Author")]
    pub author: String,
    #[serde(rename = "Art")]
    pub art: String,
    #[serde(rename = "Thumb")]
    pub thumb: String,
    #[serde(rename = "Count", default)]
    pub count: String,
    #[serde(rename = "Generated", default)]
    pub generated: bool,
    #[serde(rename = "Liked", default)]
    pub liked: bool,
}

#[derive(Clone, Debug, Default)]
pub struct LibraryData {
    pub liked_count: usize,
    pub liked_ids: Vec<String>,
    pub playlists: Vec<CollectionItem>,
    pub albums: Vec<CollectionItem>,
    pub artists: Vec<CollectionItem>,
}

#[derive(Clone, Debug)]
pub enum StreamPlan {
    DirectUrl {
        url: String,
        mime_type: String,
        codecs: String,
    },
    DashSegments {
        init_url: String,
        segments: Vec<(String, f64)>,
        mime_type: String,
        codecs: String,
    },
}

#[derive(Clone, Debug)]
pub struct OAuthStart {
    pub verification_uri: String,
    pub user_code: String,
    pub expires_in: u64,
}

#[derive(Clone, Debug)]
pub struct SearchTopHit {
    pub kind: String, // "ARTISTS" | "ALBUMS" | "TRACKS" | "PLAYLISTS" | ""
    pub value: Value,
}

#[derive(Clone, Debug, Default)]
pub struct RawSearch {
    pub top_hit: Option<SearchTopHit>,
    pub tracks: Vec<Track>,
    pub albums: Vec<CollectionItem>,
    pub playlists: Vec<CollectionItem>,
    pub artists: Vec<CollectionItem>,
}

pub fn cover_url(uuid: &str) -> String {
    let u = uuid.trim();
    if u.is_empty() {
        return String::new();
    }
    if u.starts_with("http://") || u.starts_with("https://") {
        return u.to_string();
    }
    format!("https://resources.tidal.com/images/{}/640x640.jpg", u.replace('-', "/"))
}

pub fn build_http_client(proxy_url: &str, streaming: bool) -> Result<Client, String> {
    let provider = Arc::new(rustls_rustcrypto::provider());
    let roots = rustls::RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    };
    let tls_cfg = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| format!("TLS config: {e}"))?
        .with_root_certificates(roots)
        .with_no_client_auth();

    let mut builder = Client::builder()
        .no_proxy()
        .use_preconfigured_tls(tls_cfg)
        .connect_timeout(Duration::from_secs(if streaming { 8 } else { 10 }))
        .tcp_keepalive(Duration::from_secs(if streaming { 15 } else { 20 }))
        .user_agent(USER_AGENT);

    if streaming {
        builder = builder.read_timeout(Duration::from_secs(12));
    } else {
        builder = builder.timeout(Duration::from_secs(20));
    }

    let p = proxy_url.trim();
    if !p.is_empty() {
        let proxy = reqwest::Proxy::all(p).map_err(|e| format!("Неверный прокси «{p}»: {e}"))?;
        builder = builder.proxy(proxy);
    }

    builder.build().map_err(|e| format!("HTTP клиент: {e}"))
}

pub fn parse_track(v: &Value) -> Option<Track> {
    let id = match v.get("id") {
        Some(Value::Number(n)) => n.to_string(),
        Some(Value::String(s)) if !s.trim().is_empty() => s.trim().to_string(),
        _ => return None,
    };
    if v.get("allowStreaming").and_then(Value::as_bool) == Some(false) {
        return None;
    }
    let mut title = v.get("title").and_then(Value::as_str).unwrap_or("").trim().to_string();
    if title.is_empty() {
        return None;
    }
    if let Some(ver) = v.get("version").and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty())
        && !title.to_lowercase().contains(&ver.to_lowercase())
    {
        title = format!("{title} ({ver})");
    }

    let mut artists: Vec<String> = Vec::new();
    if let Some(arr) = v.get("artists").and_then(Value::as_array) {
        for a in arr {
            if let Some(n) = a.get("name").and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty())
                && !artists.iter().any(|x| x == n)
            {
                artists.push(n.to_string());
            }
        }
    }
    if artists.is_empty()
        && let Some(n) = v.pointer("/artist/name").and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty())
    {
        artists.push(n.to_string());
    }
    let author = artists.join(", ");

    let album_title = v.pointer("/album/title").and_then(Value::as_str).unwrap_or("").trim().to_string();
    let album_id = match v.pointer("/album/id") {
        Some(Value::Number(n)) => n.to_string(),
        Some(Value::String(s)) => s.trim().to_string(),
        _ => String::new(),
    };
    let art = v
        .pointer("/album/cover")
        .and_then(Value::as_str)
        .map(cover_url)
        .unwrap_or_default();
    let duration = v.get("duration").and_then(Value::as_f64).unwrap_or(0.0);

    Some(Track {
        kind: "track".into(),
        id: id.clone(),
        title,
        author,
        album: album_title,
        album_id,
        art: art.clone(),
        thumb: art,
        url: format!("https://listen.tidal.com/track/{id}"),
        duration,
        updated: None,
    })
}

pub fn parse_album(v: &Value) -> Option<CollectionItem> {
    let raw_id = match v.get("id") {
        Some(Value::Number(n)) => n.to_string(),
        Some(Value::String(s)) if !s.trim().is_empty() => s.trim().to_string(),
        _ => return None,
    };
    let title = v.get("title").and_then(Value::as_str).unwrap_or("").trim().to_string();
    if title.is_empty() {
        return None;
    }
    let author = v
        .pointer("/artist/name")
        .and_then(Value::as_str)
        .or_else(|| v.pointer("/artists/0/name").and_then(Value::as_str))
        .unwrap_or("")
        .trim()
        .to_string();
    let art = v.get("cover").and_then(Value::as_str).map(cover_url).unwrap_or_default();
    let count = v
        .get("numberOfTracks")
        .and_then(Value::as_u64)
        .map(|n| n.to_string())
        .unwrap_or_default();
    Some(CollectionItem {
        kind: "album".into(),
        id: format!("album:{raw_id}"),
        title,
        author,
        art: art.clone(),
        thumb: art,
        count,
        generated: false,
        liked: false,
    })
}

pub fn parse_artist(v: &Value) -> Option<CollectionItem> {
    let raw_id = match v.get("id") {
        Some(Value::Number(n)) => n.to_string(),
        Some(Value::String(s)) if !s.trim().is_empty() => s.trim().to_string(),
        _ => return None,
    };
    let title = v.get("name").and_then(Value::as_str).unwrap_or("").trim().to_string();
    if title.is_empty() {
        return None;
    }
    let art = v.get("picture").and_then(Value::as_str).map(cover_url).unwrap_or_default();
    Some(CollectionItem {
        kind: "artist".into(),
        id: format!("artist:{raw_id}"),
        title,
        author: "Исполнитель".into(),
        art: art.clone(),
        thumb: art,
        count: String::new(),
        generated: false,
        liked: false,
    })
}

pub fn parse_playlist(v: &Value) -> Option<CollectionItem> {
    let raw_id = v.get("uuid").and_then(Value::as_str).unwrap_or("").trim().to_string();
    if raw_id.is_empty() {
        return None;
    }
    let title = v.get("title").and_then(Value::as_str).unwrap_or("").trim().to_string();
    if title.is_empty() {
        return None;
    }
    let author = v
        .pointer("/creator/name")
        .and_then(Value::as_str)
        .or_else(|| v.get("type").and_then(Value::as_str))
        .unwrap_or("Tidal")
        .trim()
        .to_string();
    let art = v
        .get("squareImage")
        .or_else(|| v.get("image"))
        .and_then(Value::as_str)
        .map(cover_url)
        .unwrap_or_default();
    let count = v
        .get("numberOfTracks")
        .and_then(Value::as_u64)
        .map(|n| n.to_string())
        .unwrap_or_default();
    Some(CollectionItem {
        kind: "playlist".into(),
        id: format!("playlist:{raw_id}"),
        title,
        author,
        art: art.clone(),
        thumb: art,
        count,
        generated: false,
        liked: false,
    })
}

fn parse_mix_item(v: &Value) -> Option<CollectionItem> {
    let raw_id = v.get("id").and_then(Value::as_str).unwrap_or("").trim().to_string();
    if raw_id.is_empty() {
        return None;
    }
    let mix_type = v.get("type").and_then(Value::as_str).unwrap_or("").to_uppercase();
    let title = v.get("title").and_then(Value::as_str).unwrap_or("").trim().to_string();
    if title.is_empty() {
        return None;
    }
    // Skip video-only mixes (cannot play as audio tracks)
    if mix_type.contains("VIDEO") || title.to_lowercase().contains("video") {
        return None;
    }
    let sub = v.get("subTitle").and_then(Value::as_str).unwrap_or("Tidal Mix").trim().to_string();
    let art = v
        .pointer("/images/MEDIUM/url")
        .or_else(|| v.pointer("/images/SMALL/url"))
        .or_else(|| v.pointer("/images/LARGE/url"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    Some(CollectionItem {
        kind: "playlist".into(),
        id: format!("mix:{raw_id}"),
        title,
        author: sub,
        art: art.clone(),
        thumb: art,
        count: String::new(),
        generated: true,
        liked: false,
    })
}

pub struct TidalClient {
    session_path: PathBuf,
    session: Mutex<SessionData>,
    proxy_url: Mutex<String>,
    http: Mutex<Client>,
    stream_http: Mutex<Client>,
    lib_cache: Mutex<Option<(Instant, LibraryData)>>,
    fav_cache: Mutex<Option<(Instant, Vec<Track>)>>,
    fav_fetch_lock: tokio::sync::Mutex<()>,
    fav_ids_unsupported: AtomicBool,
    rate_limit_until: Mutex<Option<Instant>>,
    stream_cache: Mutex<HashMap<(String, String), (Instant, StreamPlan)>>,
    refresh_lock: tokio::sync::Mutex<()>,
}

impl TidalClient {
    pub fn new(session_path: PathBuf, proxy_url: String) -> Result<Self, String> {
        let session = if session_path.is_file() {
            std::fs::read_to_string(&session_path)
                .ok()
                .and_then(|s| serde_json::from_str::<SessionData>(&s).ok())
                .unwrap_or_default()
        } else {
            SessionData::default()
        };
        let http = build_http_client(&proxy_url, false)?;
        let stream_http = build_http_client(&proxy_url, true)?;
        Ok(Self {
            session_path,
            session: Mutex::new(session),
            proxy_url: Mutex::new(proxy_url),
            http: Mutex::new(http),
            stream_http: Mutex::new(stream_http),
            lib_cache: Mutex::new(None),
            fav_cache: Mutex::new(None),
            fav_fetch_lock: tokio::sync::Mutex::new(()),
            fav_ids_unsupported: AtomicBool::new(false),
            rate_limit_until: Mutex::new(None),
            stream_cache: Mutex::new(HashMap::new()),
            refresh_lock: tokio::sync::Mutex::new(()),
        })
    }

    pub fn set_proxy(&self, proxy_url: String) -> Result<(), String> {
        let cur = self.proxy_url.lock().unwrap().clone();
        if cur == proxy_url {
            return Ok(());
        }
        let http = build_http_client(&proxy_url, false)?;
        let stream_http = build_http_client(&proxy_url, true)?;
        *self.http.lock().unwrap() = http;
        *self.stream_http.lock().unwrap() = stream_http;
        *self.proxy_url.lock().unwrap() = proxy_url;
        Ok(())
    }

    pub fn http_client(&self) -> Client {
        self.http.lock().unwrap().clone()
    }

    pub fn stream_client(&self) -> Client {
        self.stream_http.lock().unwrap().clone()
    }

    pub fn session(&self) -> SessionData {
        self.session.lock().unwrap().clone()
    }

    fn save_session(&self, data: &SessionData) {
        if let Ok(bytes) = serde_json::to_vec_pretty(data) {
            let tmp = self.session_path.with_extension("json.tmp");
            if std::fs::write(&tmp, &bytes).is_ok() {
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    let _ = std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600));
                }
                let _ = std::fs::rename(&tmp, &self.session_path);
            }
        }
    }

    pub fn logout(&self) {
        *self.session.lock().unwrap() = SessionData::default();
        *self.lib_cache.lock().unwrap() = None;
        *self.fav_cache.lock().unwrap() = None;
        *self.rate_limit_until.lock().unwrap() = None;
        self.stream_cache.lock().unwrap().clear();
        let _ = std::fs::remove_file(&self.session_path);
    }

    pub async fn start_oauth(self: &Arc<Self>) -> Result<OAuthStart, String> {
        let http = self.http_client();
        let resp = http
            .post(AUTH_DEVICE_URL)
            .form(&[("client_id", CLIENT_ID), ("scope", "r_usr w_usr w_sub")])
            .send()
            .await
            .map_err(|e| format!("Ошибка связи с Tidal OAuth: {e}"))?;
        let status = resp.status();
        let body: Value = resp
            .json()
            .await
            .map_err(|e| format!("Некорректный ответ OAuth ({status}): {e}"))?;
        if !status.is_success() {
            return Err(format!(
                "Tidal OAuth ({status}): {}",
                body["error_description"].as_str().unwrap_or("ошибка")
            ));
        }

        let device_code = body["deviceCode"].as_str().unwrap_or("").to_string();
        let user_code = body["userCode"].as_str().unwrap_or("").to_string();
        let raw_uri = body["verificationUriComplete"]
            .as_str()
            .or_else(|| body["verificationUri"].as_str())
            .unwrap_or("https://link.tidal.com")
            .to_string();
        let verification_uri = if raw_uri.starts_with("http") {
            raw_uri
        } else {
            format!("https://{raw_uri}")
        };
        let expires_in = body["expiresIn"].as_u64().unwrap_or(300);
        let interval = body["interval"].as_u64().unwrap_or(3).clamp(2, 10);

        if device_code.is_empty() || user_code.is_empty() {
            return Err("Tidal не вернул код авторизации".into());
        }

        let me = self.clone();
        tokio::spawn(async move {
            let deadline = Instant::now() + Duration::from_secs(expires_in);
            while Instant::now() < deadline {
                tokio::time::sleep(Duration::from_secs(interval)).await;
                let http = me.http_client();
                let res = http
                    .post(AUTH_TOKEN_URL)
                    .basic_auth(CLIENT_ID, Some(CLIENT_SECRET))
                    .form(&[
                        ("client_id", CLIENT_ID),
                        ("device_code", device_code.as_str()),
                        ("grant_type", "urn:ietf:params:oauth:grant-type:device_code"),
                        ("scope", "r_usr w_usr w_sub"),
                    ])
                    .send()
                    .await;
                let Ok(resp) = res else { continue };
                let ok = resp.status().is_success();
                let Ok(v) = resp.json::<Value>().await else { continue };
                if !ok {
                    let err = v["error"].as_str().unwrap_or("");
                    if err == "authorization_pending" || err == "slow_down" {
                        continue;
                    }
                    eprintln!("tidal oauth poll stopped: {v}");
                    return;
                }
                if let Err(e) = me.finish_login_token(v).await {
                    eprintln!("tidal finish_login_token error: {e}");
                }
                return;
            }
        });

        Ok(OAuthStart {
            verification_uri,
            user_code,
            expires_in,
        })
    }

    async fn finish_login_token(&self, v: Value) -> Result<(), String> {
        let access_token = v["access_token"].as_str().unwrap_or("").to_string();
        let refresh_token = v["refresh_token"].as_str().unwrap_or("").to_string();
        let token_type = v["token_type"].as_str().unwrap_or("Bearer").to_string();
        let expires_in = v["expires_in"].as_u64().unwrap_or(86400);
        if access_token.is_empty() {
            return Err("Пустой access_token".into());
        }

        let http = self.http_client();
        let sresp = http
            .get(format!("{API_V1}/sessions"))
            .header("Authorization", format!("{token_type} {access_token}"))
            .header("x-tidal-client-version", CLIENT_VERSION)
            .send()
            .await
            .map_err(|e| format!("sessions: {e}"))?;
        let sv: Value = sresp.json().await.map_err(|e| format!("sessions json: {e}"))?;
        let session_id = sv["sessionId"].as_str().unwrap_or("").to_string();
        let user_id = match &sv["userId"] {
            Value::Number(n) => n.to_string(),
            Value::String(s) => s.clone(),
            _ => v.pointer("/user/userId").map(|x| x.to_string().trim_matches('"').to_string()).unwrap_or_default(),
        };
        let country_code = sv["countryCode"].as_str().unwrap_or("US").to_string();
        let username = v
            .pointer("/user/username")
            .or_else(|| v.pointer("/user/email"))
            .and_then(Value::as_str)
            .map(str::to_string)
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| format!("user_{user_id}"));

        let data = SessionData {
            access_token,
            refresh_token,
            token_type,
            expiry_unix: now_secs() + expires_in,
            session_id,
            user_id,
            country_code,
            username,
        };
        self.save_session(&data);
        *self.session.lock().unwrap() = data;
        *self.lib_cache.lock().unwrap() = None;
        *self.fav_cache.lock().unwrap() = None;
        *self.rate_limit_until.lock().unwrap() = None;
        self.stream_cache.lock().unwrap().clear();
        eprintln!("tidal: OAuth login succeeded");
        Ok(())
    }

    async fn refresh_if_needed(&self, force: bool) -> Result<SessionData, String> {
        let cur = self.session();
        if !cur.is_logged_in() {
            return Err("Tidal не авторизован. Нажмите «Войти в Tidal (OAuth)» в настройках плагина.".into());
        }
        if !force && cur.expiry_unix > now_secs() + 120 {
            return Ok(cur);
        }
        let _guard = self.refresh_lock.lock().await;
        let cur2 = self.session();
        if !force && cur2.expiry_unix > now_secs() + 120 {
            return Ok(cur2);
        }
        let http = self.http_client();
        let resp = http
            .post(AUTH_TOKEN_URL)
            .form(&[
                ("grant_type", "refresh_token"),
                ("refresh_token", cur2.refresh_token.as_str()),
                ("client_id", CLIENT_ID),
                ("client_secret", CLIENT_SECRET),
            ])
            .send()
            .await
            .map_err(|e| format!("Обновление токена Tidal: {e}"))?;
        let status = resp.status();
        let v: Value = resp
            .json()
            .await
            .map_err(|e| format!("Ответ refresh ({status}): {e}"))?;
        if !status.is_success() {
            return Err(format!(
                "Токен Tidal истёк ({status}): выполните вход заново в настройках плагина"
            ));
        }
        let mut updated = cur2;
        if let Some(at) = v["access_token"].as_str().filter(|s| !s.is_empty()) {
            updated.access_token = at.to_string();
        }
        if let Some(rt) = v["refresh_token"].as_str().filter(|s| !s.is_empty()) {
            updated.refresh_token = rt.to_string();
        }
        if let Some(tt) = v["token_type"].as_str().filter(|s| !s.is_empty()) {
            updated.token_type = tt.to_string();
        }
        updated.expiry_unix = now_secs() + v["expires_in"].as_u64().unwrap_or(86400);
        self.save_session(&updated);
        *self.session.lock().unwrap() = updated.clone();
        Ok(updated)
    }

    async fn api_request(
        &self,
        method: reqwest::Method,
        base: &str,
        path: &str,
        params: &[(&str, String)],
        form: Option<&[(&str, String)]>,
    ) -> Result<Value, String> {
        let mut refreshed_auth = false;
        let mut retried_429 = false;
        for _attempt in 0..3 {
            let cooldown_wait = {
                let mut rl = self.rate_limit_until.lock().unwrap();
                if let Some(until) = *rl {
                    let now = Instant::now();
                    if until > now {
                        Some(until - now)
                    } else {
                        *rl = None;
                        None
                    }
                } else {
                    None
                }
            };
            if let Some(rem) = cooldown_wait {
                if rem <= Duration::from_secs(4) {
                    tokio::time::sleep(rem).await;
                } else {
                    return Err(format!(
                        "Tidal HTTP 429: слишком много запросов, подождите {} с",
                        rem.as_secs().max(1)
                    ));
                }
            }

            let sess = self.refresh_if_needed(refreshed_auth).await?;
            let url = format!("{}/{}", base.trim_end_matches('/'), path.trim_start_matches('/'));
            let mut qp: Vec<(&str, String)> = vec![("countryCode", sess.country_code.clone())];
            if !sess.session_id.is_empty() {
                qp.push(("sessionId", sess.session_id.clone()));
            }
            for (k, v) in params {
                qp.push((*k, v.clone()));
            }
            let mut req = self
                .http_client()
                .request(method.clone(), &url)
                .query(&qp)
                .header("Authorization", format!("{} {}", sess.token_type, sess.access_token))
                .header("x-tidal-client-version", CLIENT_VERSION);
            if let Some(f) = form {
                req = req.form(f);
            }
            let resp = req
                .send()
                .await
                .map_err(|e| format!("Ошибка сети Tidal: {e}"))?;
            let status = resp.status();
            if status.as_u16() == 401 && !refreshed_auth {
                refreshed_auth = true;
                continue;
            }
            if status.as_u16() == 429 {
                let retry_after = parse_retry_after_secs(
                    resp.headers().get("retry-after").and_then(|h| h.to_str().ok()),
                );
                eprintln!(
                    "tidal: HTTP 429 on {path} (retry_after={retry_after:?}s, retried={retried_429})"
                );
                if !retried_429 && retry_after.unwrap_or(3) <= 5 {
                    retried_429 = true;
                    let wait = Duration::from_secs(retry_after.unwrap_or(3).clamp(1, 5));
                    *self.rate_limit_until.lock().unwrap() = Some(Instant::now() + wait);
                    tokio::time::sleep(wait).await;
                    continue;
                }
                let cooldown = retry_after.unwrap_or(10).clamp(5, 30);
                *self.rate_limit_until.lock().unwrap() =
                    Some(Instant::now() + Duration::from_secs(cooldown));
                return Err(format!(
                    "Tidal HTTP 429: слишком много запросов, подождите {cooldown} с"
                ));
            }
            let text = resp.text().await.unwrap_or_default();
            if !status.is_success() {
                return Err(format!(
                    "Tidal HTTP {}: {}",
                    status.as_u16(),
                    text.chars().take(160).collect::<String>()
                ));
            }
            *self.rate_limit_until.lock().unwrap() = None;
            if text.trim().is_empty() {
                return Ok(Value::Null);
            }
            return serde_json::from_str(&text)
                .map_err(|e| format!("Некорректный JSON Tidal: {e}"));
        }
        Err("Не удалось авторизоваться в Tidal".into())
    }

    pub async fn get_v1(&self, path: &str, params: &[(&str, String)]) -> Result<Value, String> {
        self.api_request(reqwest::Method::GET, API_V1, path, params, None).await
    }

    pub async fn get_v2(&self, path: &str, params: &[(&str, String)]) -> Result<Value, String> {
        self.api_request(reqwest::Method::GET, API_V2, path, params, None).await
    }

    pub async fn search_raw(&self, query: &str, types: &str, limit: usize) -> Result<RawSearch, String> {
        let v = self
            .get_v1(
                "search",
                &[
                    ("query", query.to_string()),
                    ("types", types.to_string()),
                    ("limit", limit.to_string()),
                ],
            )
            .await?;

        let top_hit = v.get("topHit").filter(|x| x.is_object()).map(|th| SearchTopHit {
            kind: th["type"].as_str().unwrap_or("").to_uppercase(),
            value: th["value"].clone(),
        });

        let tracks = v
            .pointer("/tracks/items")
            .and_then(Value::as_array)
            .map(|a| a.iter().filter_map(parse_track).collect())
            .unwrap_or_default();
        let albums = v
            .pointer("/albums/items")
            .and_then(Value::as_array)
            .map(|a| a.iter().filter_map(parse_album).collect())
            .unwrap_or_default();
        let playlists = v
            .pointer("/playlists/items")
            .and_then(Value::as_array)
            .map(|a| a.iter().filter_map(parse_playlist).collect())
            .unwrap_or_default();
        let artists = v
            .pointer("/artists/items")
            .and_then(Value::as_array)
            .map(|a| a.iter().filter_map(parse_artist).collect())
            .unwrap_or_default();

        Ok(RawSearch {
            top_hit,
            tracks,
            albums,
            playlists,
            artists,
        })
    }

    pub async fn get_track(&self, track_id: &str) -> Result<Track, String> {
        let v = self.get_v1(&format!("tracks/{track_id}"), &[]).await?;
        parse_track(&v).ok_or_else(|| "Трек не найден или недоступен".into())
    }

    pub async fn get_track_radio(&self, track_id: &str, limit: usize) -> Result<Vec<Track>, String> {
        let v = self
            .get_v1(&format!("tracks/{track_id}/radio"), &[("limit", limit.to_string())])
            .await?;
        Ok(v.get("items")
            .and_then(Value::as_array)
            .map(|a| {
                a.iter()
                    .filter_map(parse_track)
                    .filter(|t| t.id != track_id)
                    .collect()
            })
            .unwrap_or_default())
    }

    pub async fn get_album_tracks(&self, album_id: &str) -> Result<(String, Vec<Track>), String> {
        let aid = album_id.strip_prefix("album:").unwrap_or(album_id);
        let p_meta = format!("albums/{aid}");
        let p_tr = format!("albums/{aid}/tracks");
        let q_tr = [("limit", "100".to_string())];
        let (meta_res, tr_res) = tokio::join!(
            self.get_v1(&p_meta, &[]),
            self.get_v1(&p_tr, &q_tr)
        );
        let title = meta_res
            .ok()
            .and_then(|m| m["title"].as_str().map(str::to_string))
            .unwrap_or_default();
        let v = tr_res?;
        let tracks = v
            .get("items")
            .and_then(Value::as_array)
            .map(|a| a.iter().filter_map(parse_track).collect())
            .unwrap_or_default();
        Ok((title, tracks))
    }

    async fn fetch_paginated_tracks(
        &self,
        path: &str,
        extra_params: &[(&str, String)],
        unwrap_item: bool,
        max_items: usize,
        label: &str,
    ) -> Result<Vec<Track>, String> {
        let t0 = Instant::now();
        let max_items = max_items.clamp(1, MAX_COLLECTION_TRACKS);
        let req_limit = max_items.min(100);

        let mut p0: Vec<(&str, String)> = Vec::with_capacity(extra_params.len() + 2);
        p0.extend_from_slice(extra_params);
        p0.push(("limit", req_limit.to_string()));
        p0.push(("offset", "0".to_string()));

        let v0 = self.get_v1(path, &p0).await?;
        let total = v0
            .get("totalNumberOfItems")
            .and_then(Value::as_u64)
            .map(|n| n as usize);
        let returned_limit = v0
            .get("limit")
            .and_then(Value::as_u64)
            .map(|n| n as usize);

        let parse_page = |v: &Value| -> (usize, Vec<Track>) {
            let Some(items) = v.get("items").and_then(Value::as_array) else {
                return (0, Vec::new());
            };
            let raw_len = items.len();
            let parsed = items
                .iter()
                .filter_map(|row| {
                    let obj = if unwrap_item {
                        row.get("item").unwrap_or(row)
                    } else {
                        row
                    };
                    parse_track(obj)
                })
                .collect();
            (raw_len, parsed)
        };

        let (first_items_len, first_tracks) = parse_page(&v0);
        let step = effective_page_step(req_limit, returned_limit, first_items_len);

        let mut all = Vec::new();
        let mut seen = HashSet::new();
        let append_unique = |all: &mut Vec<Track>, seen: &mut HashSet<String>, tracks: Vec<Track>| {
            for tr in tracks {
                if !tr.id.is_empty() && seen.insert(tr.id.clone()) {
                    all.push(tr);
                    if all.len() >= max_items {
                        return true;
                    }
                }
            }
            all.len() >= max_items
        };
        let _ = append_unique(&mut all, &mut seen, first_tracks);

        let mut page_count = 1usize;
        let mut failed_pages = 0usize;

        if let Some(t) = total {
            let offsets = plan_remaining_offsets(t, step, max_items);
            if !offsets.is_empty() {
                page_count += offsets.len();
                let extra_owned: Vec<(&str, String)> = extra_params.to_vec();
                let mut fetched: Vec<(usize, Vec<Track>, bool)> = stream::iter(offsets)
                    .map(|off| {
                        let extra = extra_owned.clone();
                        async move {
                            let mut qp: Vec<(&str, String)> = Vec::with_capacity(extra.len() + 2);
                            qp.extend_from_slice(&extra);
                            qp.push(("limit", step.to_string()));
                            qp.push(("offset", off.to_string()));

                            let mut last_err = String::new();
                            for attempt in 0..2 {
                                match self.get_v1(path, &qp).await {
                                    Ok(v) => {
                                        let (_, tracks) = parse_page(&v);
                                        return (off, tracks, false);
                                    }
                                    Err(e) => {
                                        let is_429 = e.contains("429");
                                        last_err = e;
                                        if is_429 {
                                            break;
                                        }
                                        if attempt == 0 {
                                            tokio::time::sleep(Duration::from_millis(300)).await;
                                        }
                                    }
                                }
                            }
                            eprintln!("tidal: page offset={off} failed for {label}: {last_err}");
                            (off, Vec::new(), true)
                        }
                    })
                    .buffer_unordered(2)
                    .collect()
                    .await;

                fetched.sort_by_key(|(off, _, _)| *off);
                for (_, tracks, failed) in fetched {
                    if failed {
                        failed_pages += 1;
                    }
                    if append_unique(&mut all, &mut seen, tracks) {
                        break;
                    }
                }
            }
        } else if first_items_len > 0 {
            let mut offset = step;
            while all.len() < max_items && page_count < 100 {
                let mut qp: Vec<(&str, String)> = Vec::with_capacity(extra_params.len() + 2);
                qp.extend_from_slice(extra_params);
                qp.push(("limit", step.to_string()));
                qp.push(("offset", offset.to_string()));
                let Ok(v) = self.get_v1(path, &qp).await else {
                    failed_pages += 1;
                    break;
                };
                page_count += 1;
                let (raw_len, tracks) = parse_page(&v);
                if raw_len == 0 {
                    break;
                }
                if append_unique(&mut all, &mut seen, tracks) {
                    break;
                }
                offset += step;
            }
        }

        eprintln!(
            "tidal: fetched {label} loaded={} total={total:?} step={step} pages={page_count} failed={failed_pages} in {} ms",
            all.len(),
            t0.elapsed().as_millis()
        );
        Ok(all)
    }

    pub async fn get_playlist_tracks(&self, playlist_id: &str, limit: usize) -> Result<(String, Vec<Track>), String> {
        let pid = playlist_id.strip_prefix("playlist:").unwrap_or(playlist_id);
        let p_meta = format!("playlists/{pid}");
        let p_tr = format!("playlists/{pid}/tracks");
        let max_items = if limit == 0 { MAX_COLLECTION_TRACKS } else { limit };
        let (meta_res, tr_res) = tokio::join!(
            self.get_v1(&p_meta, &[]),
            self.fetch_paginated_tracks(&p_tr, &[], false, max_items, "playlist"),
        );
        let title = meta_res
            .ok()
            .and_then(|m| m["title"].as_str().map(str::to_string))
            .unwrap_or_default();
        let tracks = tr_res?;
        Ok((title, tracks))
    }

    pub async fn get_artist_top_tracks(&self, artist_id: &str, limit: usize) -> Result<(String, Vec<Track>), String> {
        let arid = artist_id.strip_prefix("artist:").unwrap_or(artist_id);
        let p_meta = format!("artists/{arid}");
        let p_tr = format!("artists/{arid}/toptracks");
        let q_tr = [("limit", limit.to_string())];
        let (meta_res, tr_res) = tokio::join!(
            self.get_v1(&p_meta, &[]),
            self.get_v1(&p_tr, &q_tr)
        );
        let title = meta_res
            .ok()
            .and_then(|m| m["name"].as_str().map(str::to_string))
            .unwrap_or_default();
        let mut tracks: Vec<Track> = Vec::new();
        let mut seen = HashSet::new();
        if let Ok(v) = tr_res
            && let Some(arr) = v.get("items").and_then(Value::as_array)
        {
            for item in arr {
                if let Some(tr) = parse_track(item) {
                    let key = crate::resolver::norm_text(&tr.title);
                    if !key.is_empty() && !seen.insert(key) {
                        continue;
                    }
                    tracks.push(tr);
                }
            }
        }
        if tracks.is_empty() && !title.is_empty()
            && let Ok(sr) = self.search_raw(&title, "TRACKS", 25).await
        {
            for tr in sr.tracks {
                let key = crate::resolver::norm_text(&tr.title);
                if !key.is_empty() && !seen.insert(key) {
                    continue;
                }
                tracks.push(tr);
            }
        }
        Ok((title, tracks))
    }

    pub async fn get_mix_tracks(&self, mix_id: &str) -> Result<(String, Vec<Track>), String> {
        let mid = mix_id.strip_prefix("mix:").unwrap_or(mix_id);
        let v = self
            .get_v1(
                "pages/mix",
                &[
                    ("mixId", mid.to_string()),
                    ("deviceType", "BROWSER".into()),
                    ("locale", "en_US".into()),
                ],
            )
            .await?;
        let mut title = v["title"].as_str().unwrap_or("").trim().to_string();
        let mut tracks = Vec::new();
        if let Some(rows) = v.get("rows").and_then(Value::as_array) {
            for row in rows {
                if let Some(mods) = row.get("modules").and_then(Value::as_array) {
                    for m in mods {
                        if title.is_empty()
                            && let Some(t) = m.pointer("/mix/title").and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty())
                        {
                            title = t.to_string();
                        }
                        if let Some(items) = m.pointer("/pagedList/items").and_then(Value::as_array) {
                            for item in items {
                                if let Some(tr) = parse_track(item) {
                                    tracks.push(tr);
                                }
                            }
                        }
                    }
                }
            }
        }
        if title.is_empty() {
            title = "Tidal Mix".into();
        }
        Ok((title, tracks))
    }

    pub async fn get_all_favorite_tracks(&self, refresh: bool) -> Result<Vec<Track>, String> {
        if !refresh
            && let Some((at, cached)) = self.fav_cache.lock().unwrap().as_ref()
            && at.elapsed() < FAV_CACHE_TTL
        {
            return Ok(cached.clone());
        }
        let _guard = self.fav_fetch_lock.lock().await;
        if !refresh
            && let Some((at, cached)) = self.fav_cache.lock().unwrap().as_ref()
            && at.elapsed() < FAV_CACHE_TTL
        {
            return Ok(cached.clone());
        }
        let sess = self.refresh_if_needed(false).await?;
        let path = format!("users/{}/favorites/tracks", sess.user_id);
        let ordered_params = [("order", "DATE".into()), ("orderDirection", "DESC".into())];
        let tracks = match self
            .fetch_paginated_tracks(&path, &ordered_params, true, MAX_COLLECTION_TRACKS, "favorites")
            .await
        {
            Ok(t) => t,
            Err(e) if e.contains("HTTP 400") => {
                eprintln!("tidal: favorites order=DATE returned 400, retrying without order params");
                self.fetch_paginated_tracks(&path, &[], true, MAX_COLLECTION_TRACKS, "favorites")
                    .await?
            }
            Err(e) => return Err(e),
        };
        *self.fav_cache.lock().unwrap() = Some((Instant::now(), tracks.clone()));
        Ok(tracks)
    }

    /// Liked track IDs. Tries the single lightweight `favorites/ids` request first;
    /// if Tidal does not support it, falls back to the (cached, coalesced) paginated list.
    pub async fn get_favorite_track_ids(&self) -> Result<HashSet<String>, String> {
        if !self.fav_ids_unsupported.load(Ordering::Relaxed) {
            let sess = self.refresh_if_needed(false).await?;
            match self.get_v1(&format!("users/{}/favorites/ids", sess.user_id), &[]).await {
                Ok(v) => {
                    if let Some(ids) = parse_favorite_track_ids(&v) {
                        eprintln!("tidal: favorites/ids -> {} liked tracks (1 request)", ids.len());
                        return Ok(ids);
                    }
                    eprintln!("tidal: favorites/ids unexpected shape, using paginated favorites");
                    self.fav_ids_unsupported.store(true, Ordering::Relaxed);
                }
                Err(e) if e.contains("429") => return Err(e),
                Err(e) => {
                    eprintln!("tidal: favorites/ids unsupported ({e}), using paginated favorites");
                    self.fav_ids_unsupported.store(true, Ordering::Relaxed);
                }
            }
        }
        let tracks = self.get_all_favorite_tracks(false).await?;
        Ok(tracks.into_iter().map(|t| t.id).collect())
    }

    #[allow(dead_code)]
    pub async fn get_favorite_tracks(&self, limit: usize) -> Result<Vec<Track>, String> {
        let mut tracks = self.get_all_favorite_tracks(false).await?;
        if limit > 0 && tracks.len() > limit {
            tracks.truncate(limit);
        }
        Ok(tracks)
    }

    pub async fn like_track(&self, track_id: &str, liked: bool) -> Result<(), String> {
        let sess = self.refresh_if_needed(false).await?;
        if liked {
            self.api_request(
                reqwest::Method::POST,
                API_V1,
                &format!("users/{}/favorites/tracks", sess.user_id),
                &[],
                Some(&[("trackId", track_id.to_string())]),
            )
            .await?;
        } else {
            self.api_request(
                reqwest::Method::DELETE,
                API_V1,
                &format!("users/{}/favorites/tracks/{track_id}", sess.user_id),
                &[],
                None,
            )
            .await?;
        }
        *self.lib_cache.lock().unwrap() = None;
        *self.fav_cache.lock().unwrap() = None;
        Ok(())
    }

    pub async fn get_library(&self, refresh: bool) -> Result<LibraryData, String> {
        if !refresh
            && let Some((at, data)) = self.lib_cache.lock().unwrap().as_ref()
            && at.elapsed() < Duration::from_secs(300)
        {
            return Ok(data.clone());
        }

        let sess = self.refresh_if_needed(false).await?;
        let uid = sess.user_id.clone();

        let q_mix = [("deviceType", "BROWSER".to_string()), ("locale", "en_US".to_string())];
        let p_user_pls = format!("users/{uid}/playlists");
        let q_50 = [("limit", "50".to_string())];
        let q_v2_pls = [
            ("folderId", "root".to_string()),
            ("offset", "0".to_string()),
            ("limit", "50".to_string()),
            ("includeOnly", "PLAYLIST".to_string()),
            ("order", "DATE".to_string()),
            ("orderDirection", "DESC".to_string()),
        ];
        let p_fav_albs = format!("users/{uid}/favorites/albums");
        let p_fav_arts = format!("users/{uid}/favorites/artists");

        let fav_tracks_r = self.get_all_favorite_tracks(refresh).await;
        let (mixes_r, user_pls_r, fav_pls_r) = tokio::join!(
            self.get_v1("pages/my_collection_my_mixes", &q_mix),
            self.get_v1(&p_user_pls, &q_50),
            self.get_v2("my-collection/playlists/folders", &q_v2_pls),
        );
        let (fav_albs_r, fav_arts_r) = tokio::join!(
            self.get_v1(&p_fav_albs, &q_50),
            self.get_v1(&p_fav_arts, &q_50),
        );

        let liked_ids: Vec<String> = match fav_tracks_r {
            Ok(tracks) => tracks.into_iter().map(|t| t.id).collect(),
            Err(_) => Vec::new(),
        };

        let mut playlists = Vec::new();
        if !liked_ids.is_empty() {
            playlists.push(CollectionItem {
                kind: "playlist".into(),
                id: "liked".into(),
                title: "Мне нравится".into(),
                author: "Tidal".into(),
                art: String::new(),
                thumb: String::new(),
                count: liked_ids.len().to_string(),
                generated: false,
                liked: true,
            });
        }

        let mut seen_pl = HashSet::new();
        if let Ok(v) = mixes_r
            && let Some(rows) = v.get("rows").and_then(Value::as_array)
        {
            for row in rows {
                if let Some(mods) = row.get("modules").and_then(Value::as_array) {
                    for m in mods {
                        if let Some(items) = m.pointer("/pagedList/items").and_then(Value::as_array) {
                            for item in items {
                                if let Some(mix) = parse_mix_item(item)
                                    && seen_pl.insert(mix.id.clone())
                                {
                                    playlists.push(mix);
                                }
                            }
                        }
                    }
                }
            }
        }

        if let Ok(v) = user_pls_r
            && let Some(arr) = v.get("items").and_then(Value::as_array)
        {
            for item in arr {
                if let Some(pl) = parse_playlist(item)
                    && seen_pl.insert(pl.id.clone())
                {
                    playlists.push(pl);
                }
            }
        }

        if let Ok(v) = fav_pls_r
            && let Some(arr) = v.get("items").and_then(Value::as_array)
        {
            for row in arr {
                let item = row.get("data").unwrap_or(row);
                if let Some(pl) = parse_playlist(item)
                    && seen_pl.insert(pl.id.clone())
                {
                    playlists.push(pl);
                }
            }
        }

        let mut albums = Vec::new();
        if let Ok(v) = fav_albs_r
            && let Some(arr) = v.get("items").and_then(Value::as_array)
        {
            for row in arr {
                if let Some(a) = parse_album(row.get("item").unwrap_or(row)) {
                    albums.push(a);
                }
            }
        }

        let mut artists = Vec::new();
        if let Ok(v) = fav_arts_r
            && let Some(arr) = v.get("items").and_then(Value::as_array)
        {
            for row in arr {
                if let Some(a) = parse_artist(row.get("item").unwrap_or(row)) {
                    artists.push(a);
                }
            }
        }

        let data = LibraryData {
            liked_count: liked_ids.len(),
            liked_ids,
            playlists,
            albums,
            artists,
        };
        *self.lib_cache.lock().unwrap() = Some((Instant::now(), data.clone()));
        Ok(data)
    }

    pub async fn fetch_collection_tracks(&self, cid: &str) -> Result<(String, Vec<Track>), String> {
        self.fetch_collection_tracks_with_refresh(cid, false).await
    }

    pub async fn fetch_collection_tracks_with_refresh(&self, cid: &str, refresh: bool) -> Result<(String, Vec<Track>), String> {
        let cid = cid.trim();
        if cid == "liked" {
            let tracks = self.get_all_favorite_tracks(refresh).await?;
            Ok(("Мне нравится".into(), tracks))
        } else if cid.starts_with("mix:") {
            self.get_mix_tracks(cid).await
        } else if cid.starts_with("album:") {
            self.get_album_tracks(cid).await
        } else if cid.starts_with("artist:") {
            self.get_artist_top_tracks(cid, 40).await
        } else {
            self.get_playlist_tracks(cid, MAX_COLLECTION_TRACKS).await
        }
    }

    pub async fn get_autoplay(&self, limit: usize) -> Result<(String, Vec<Track>), String> {
        if let Ok(lib) = self.get_library(false).await {
            for pl in &lib.playlists {
                if pl.id.starts_with("mix:")
                    && let Ok((title, mut tracks)) = self.get_mix_tracks(&pl.id).await
                    && !tracks.is_empty()
                {
                    let mut rng = rand::thread_rng();
                    tracks.shuffle(&mut rng);
                    tracks.truncate(limit);
                    return Ok((title, tracks));
                }
            }
        }
        if let Ok(mut favs) = self.get_all_favorite_tracks(false).await
            && !favs.is_empty()
        {
            let mut rng = rand::thread_rng();
            favs.shuffle(&mut rng);
            favs.truncate(limit);
            return Ok(("Мне нравится".into(), favs));
        }
        let sr = self.search_raw("top hits", "TRACKS", limit).await?;
        Ok(("Tidal".into(), sr.tracks))
    }

    pub fn has_cached_stream_plan(&self, track_id: &str, quality: &str) -> bool {
        let key = (track_id.to_string(), quality.to_uppercase());
        let cache = self.stream_cache.lock().unwrap();
        cache
            .get(&key)
            .is_some_and(|(at, _)| at.elapsed() < STREAM_CACHE_TTL)
    }

    fn cache_stream_plan(&self, track_id: &str, quality: &str, plan: &StreamPlan) {
        let key = (track_id.to_string(), quality.to_uppercase());
        let mut cache = self.stream_cache.lock().unwrap();
        cache.retain(|_, (at, _)| at.elapsed() < STREAM_CACHE_TTL);
        if cache.len() >= STREAM_CACHE_MAX && !cache.contains_key(&key) {
            if let Some(oldest_key) = cache
                .iter()
                .min_by_key(|(_, (at, _))| *at)
                .map(|(k, _)| k.clone())
            {
                cache.remove(&oldest_key);
            }
        }
        cache.insert(key, (Instant::now(), plan.clone()));
    }

    pub async fn get_stream_plan_fresh(&self, track_id: &str, quality: &str) -> Result<StreamPlan, String> {
        let key = (track_id.to_string(), quality.to_uppercase());
        self.stream_cache.lock().unwrap().remove(&key);
        self.fetch_stream_plan(track_id, quality).await
    }

    pub async fn get_stream_plan(&self, track_id: &str, quality: &str) -> Result<StreamPlan, String> {
        let key = (track_id.to_string(), quality.to_uppercase());
        if let Some((at, plan)) = self.stream_cache.lock().unwrap().get(&key)
            && at.elapsed() < STREAM_CACHE_TTL
        {
            return Ok(plan.clone());
        }
        self.fetch_stream_plan(track_id, quality).await
    }

    async fn fetch_stream_plan(&self, track_id: &str, quality: &str) -> Result<StreamPlan, String> {
        let candidates: Vec<&str> = match quality.to_uppercase().as_str() {
            "HIGH" => vec!["HIGH", "LOW"],
            "LOW" => vec!["LOW"],
            _ => vec!["LOSSLESS", "HIGH", "LOW"],
        };
        let mut last_err = String::from("Нет доступного потока");

        for q in candidates {
            let res = self
                .get_v1(
                    &format!("tracks/{track_id}/playbackinfopostpaywall"),
                    &[
                        ("playbackmode", "STREAM".into()),
                        ("audioquality", q.into()),
                        ("assetpresentation", "FULL".into()),
                    ],
                )
                .await;
            let v = match res {
                Ok(v) => v,
                Err(e) if e.contains("429") => {
                    return Err(format!("Не удалось получить аудиопоток Tidal: {e}"));
                }
                Err(e) => {
                    last_err = e;
                    continue;
                }
            };
            let mime = v["manifestMimeType"].as_str().unwrap_or("");
            let manifest_b64 = v["manifest"].as_str().unwrap_or("");
            if manifest_b64.is_empty() {
                last_err = "Пустой manifest от Tidal".into();
                continue;
            }
            let decoded = match B64.decode(manifest_b64.trim()) {
                Ok(b) => b,
                Err(e) => {
                    last_err = format!("Base64 manifest: {e}");
                    continue;
                }
            };

            if mime.contains("tidal.bts") {
                if let Ok(mv) = serde_json::from_slice::<Value>(&decoded) {
                    if let Some(url) = mv["urls"].as_array().and_then(|a| a.first()).and_then(Value::as_str) {
                        let mtype = mv["mimeType"].as_str().unwrap_or("").to_string();
                        let codecs = mv["codecs"].as_str().unwrap_or("").to_string();
                        eprintln!("tidal: track {track_id} ({q}) -> BTS {mtype} ({codecs})");
                        let plan = StreamPlan::DirectUrl {
                            url: url.to_string(),
                            mime_type: mtype,
                            codecs,
                        };
                        self.cache_stream_plan(track_id, quality, &plan);
                        return Ok(plan);
                    }
                }
            } else if mime.contains("dash+xml") {
                let xml = String::from_utf8_lossy(&decoded);
                match parse_dash_mpd(&xml) {
                    Ok(plan) => {
                        eprintln!("tidal: track {track_id} ({q}) -> DASH MPD");
                        self.cache_stream_plan(track_id, quality, &plan);
                        return Ok(plan);
                    }
                    Err(e) => {
                        last_err = format!("DASH MPD: {e}");
                        continue;
                    }
                }
            } else {
                last_err = format!("Неподдерживаемый manifestMimeType: {mime}");
            }
        }
        Err(format!("Не удалось получить аудиопоток Tidal: {last_err}"))
    }
}

fn parse_dash_mpd(xml: &str) -> Result<StreamPlan, String> {
    let doc = roxmltree::Document::parse(xml).map_err(|e| format!("XML: {e}"))?;
    let mut best_rep: Option<(u64, roxmltree::Node)> = None;

    for node in doc.descendants() {
        if node.has_tag_name("Representation") {
            let bw = node
                .attribute("bandwidth")
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(0);
            if best_rep.is_none_or(|(b, _)| bw >= b) {
                best_rep = Some((bw, node));
            }
        }
    }
    let (_, rep) = best_rep.ok_or("Нет Representation в MPD")?;
    let codecs = rep.attribute("codecs").unwrap_or("").to_string();
    let mime_type = rep
        .attribute("mimeType")
        .or_else(|| rep.parent().and_then(|p| p.attribute("mimeType")))
        .unwrap_or("audio/mp4")
        .to_string();

    let tmpl = rep
        .descendants()
        .find(|n| n.has_tag_name("SegmentTemplate"))
        .or_else(|| {
            rep.parent()
                .and_then(|p| p.children().find(|n| n.has_tag_name("SegmentTemplate")))
        })
        .ok_or("Нет SegmentTemplate в MPD")?;

    let init_url = tmpl
        .attribute("initialization")
        .ok_or("Нет initialization в SegmentTemplate")?
        .to_string();
    let media_tmpl = tmpl
        .attribute("media")
        .ok_or("Нет media в SegmentTemplate")?
        .to_string();
    let timescale = tmpl
        .attribute("timescale")
        .and_then(|s| s.parse::<f64>().ok())
        .filter(|&x| x > 0.0)
        .unwrap_or(44100.0);
    let mut seg_num: u64 = tmpl
        .attribute("startNumber")
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(1);

    let mut segments: Vec<(String, f64)> = Vec::new();
    if let Some(timeline) = tmpl.children().find(|n| n.has_tag_name("SegmentTimeline")) {
        let mut cur_t: u64 = 0;
        for s in timeline.children().filter(|n| n.has_tag_name("S")) {
            if let Some(t) = s.attribute("t").and_then(|x| x.parse::<u64>().ok()) {
                cur_t = t;
            }
            let d = s.attribute("d").and_then(|x| x.parse::<u64>().ok()).unwrap_or(0);
            let r = s.attribute("r").and_then(|x| x.parse::<i64>().ok()).unwrap_or(0);
            let count = (r.max(0) + 1) as u64;
            let dur_sec = d as f64 / timescale;
            for _ in 0..count {
                let url = media_tmpl
                    .replace("$Number$", &seg_num.to_string())
                    .replace("$Time$", &cur_t.to_string());
                segments.push((url, dur_sec));
                seg_num += 1;
                cur_t += d;
            }
        }
    }

    if segments.is_empty() {
        return Err("Пустой SegmentTimeline в MPD".into());
    }

    Ok(StreamPlan::DashSegments {
        init_url,
        segments,
        mime_type,
        codecs,
    })
}

#[cfg(test)]
mod tests {
    use super::{effective_page_step, plan_remaining_offsets};

    #[test]
    fn pagination_does_not_stop_when_page_one_has_unavailable_tracks() {
        // Tidal returned limit=100, total=350, only 98 playable items on page 1.
        let step = effective_page_step(100, Some(100), 98);
        assert_eq!(step, 100);
        assert_eq!(plan_remaining_offsets(350, step, 10_000), vec![100, 200, 300]);

        // Server caps returned limit to 50.
        let capped_step = effective_page_step(100, Some(50), 49);
        assert_eq!(capped_step, 50);
        assert_eq!(plan_remaining_offsets(180, capped_step, 10_000), vec![50, 100, 150]);

        // Large library > 500 tracks loads past the old 500 cap.
        let big = plan_remaining_offsets(1200, 100, 10_000);
        assert_eq!(big.len(), 11);
        assert_eq!(*big.last().unwrap(), 1100);

        // Fallback when server omits `limit`.
        assert_eq!(effective_page_step(100, None, 98), 98);
        assert!(plan_remaining_offsets(98, 100, 10_000).is_empty());
    }

    #[test]
    fn parse_favorite_track_ids_handles_numbers_strings_and_bad_shape() {
        use super::parse_favorite_track_ids;
        let v = serde_json::json!({"TRACK": [123, "456", "", null], "ALBUM": [1]});
        let ids = parse_favorite_track_ids(&v).unwrap();
        assert_eq!(ids.len(), 2);
        assert!(ids.contains("123") && ids.contains("456"));
        assert!(parse_favorite_track_ids(&serde_json::json!({"TRACK": []})).unwrap().is_empty());
        assert!(parse_favorite_track_ids(&serde_json::json!({"items": []})).is_none());
    }

    #[test]
    fn parse_retry_after_secs_handles_numeric_and_invalid() {
        use super::parse_retry_after_secs;
        assert_eq!(parse_retry_after_secs(Some("7")), Some(7));
        assert_eq!(parse_retry_after_secs(Some(" 12 ")), Some(12));
        assert_eq!(parse_retry_after_secs(Some("0")), Some(0));
        assert_eq!(parse_retry_after_secs(Some("invalid")), None);
        assert_eq!(parse_retry_after_secs(Some("-3")), None);
        assert_eq!(parse_retry_after_secs(None), None);
    }

    #[test]
    fn stream_plan_cache_hits_and_evicts() {
        use super::{STREAM_CACHE_MAX, StreamPlan, TidalClient};
        let client = TidalClient::new(
            std::env::temp_dir().join("yajarvis-tidal-cache-test-none.json"),
            String::new(),
        )
        .unwrap();
        let mk_plan = |i: usize| StreamPlan::DirectUrl {
            url: format!("https://example.com/{i}.mp4"),
            mime_type: "audio/mp4".into(),
            codecs: "mp4a.40.2".into(),
        };
        assert!(!client.has_cached_stream_plan("1", "LOSSLESS"));
        client.cache_stream_plan("1", "lossless", &mk_plan(1));
        assert!(client.has_cached_stream_plan("1", "LOSSLESS"));
        for i in 2..=(STREAM_CACHE_MAX + 5) {
            client.cache_stream_plan(&i.to_string(), "LOSSLESS", &mk_plan(i));
        }
        assert!(client.stream_cache.lock().unwrap().len() <= STREAM_CACHE_MAX);
        assert!(!client.has_cached_stream_plan("1", "LOSSLESS"));
        assert!(client.has_cached_stream_plan(&(STREAM_CACHE_MAX + 5).to_string(), "LOSSLESS"));
    }
}
