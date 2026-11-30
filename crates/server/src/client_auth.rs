//! Client pairing and authentication.
//!
//! The app is normally driven from the machine it runs on (the desktop shell or
//! a local browser, both loopback). When the same server is exposed on a VPS so
//! external client apps can reach it, a bare `0.0.0.0` bind would let anyone on
//! the internet operate live trading. This module adds a deliberate pairing gate
//! on top:
//!
//!   1. A generated client app carries a permanent, unique `client_id`.
//!   2. On first run the client app generates a high-entropy `access_token`.
//!   3. The operator copies `client_id` + `access_token` into the algo (the admin
//!      endpoints below). The server stores only `sha256(access_token)` - never
//!      the raw secret - in `clients.json`.
//!   4. The client calls `/api/client/login`; on a constant-time hash match the
//!      server mints a short-lived random session token (returned in the body and
//!      as an HttpOnly cookie).
//!   5. When enforcement is on, every `/api/*` and `/ws` request from a
//!      non-loopback peer must present a valid session. Loopback (the operator's
//!      own machine / SSH tunnel) is always trusted so local use is unchanged.
//!
//! Enforcement turns on automatically as soon as at least one enabled client is
//! paired, or explicitly via `ALGO_REQUIRE_CLIENT_AUTH=1`. Admin calls are
//! authenticated with `ALGO_ADMIN_KEY` (header `x-admin-key`) or, when no key is
//! configured, are accepted from loopback only.
//!
//! Transport security (HTTPS) is expected to be terminated by a reverse proxy in
//! front of the server; the session cookie is marked `Secure` automatically when
//! the request arrives over `x-forwarded-proto: https`.

use axum::{
    body::Body,
    extract::ConnectInfo,
    http::{header, HeaderMap, Method, Request, StatusCode},
    middleware::Next,
    response::{IntoResponse, Json, Response},
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Mutex, OnceLock};
use subtle::ConstantTimeEq;

/// File (inside the data dir) that holds the paired-client allowlist.
const CLIENTS_FILE: &str = "clients.json";
/// How long a minted session token stays valid.
const SESSION_TTL_SECS: i64 = 12 * 3600;
/// Cookie that carries the session for the browser UI.
const COOKIE_NAME: &str = "algo_session";
/// Failed logins allowed per client in the rolling window before a short lock.
const MAX_FAILS: u32 = 8;
const FAIL_WINDOW_SECS: i64 = 60;
/// Minimum lengths so a weak pairing can never be stored.
const MIN_CLIENT_ID_LEN: usize = 8;
const MIN_TOKEN_LEN: usize = 24;

#[derive(Clone, Serialize, Deserialize)]
struct ClientRecord {
    client_id: String,
    /// Hex `sha256(access_token)`. The raw token is never persisted. Empty
    /// means the id was pre-issued by the generator and the client has not yet
    /// registered its access token.
    #[serde(default)]
    token_sha256: String,
    #[serde(default)]
    label: String,
    #[serde(default = "default_true")]
    enabled: bool,
    #[serde(default)]
    created_at: i64,
}

fn default_true() -> bool {
    true
}

#[derive(Clone)]
struct Session {
    client_id: String,
    expires_at: i64,
}

#[derive(Default, Clone)]
struct RateBucket {
    count: u32,
    window_start: i64,
}

#[derive(Default)]
struct Store {
    clients: Vec<ClientRecord>,
    sessions: HashMap<String, Session>,
    fails: HashMap<String, RateBucket>,
    loaded: bool,
}

fn store() -> &'static Mutex<Store> {
    static STORE: OnceLock<Mutex<Store>> = OnceLock::new();
    STORE.get_or_init(|| Mutex::new(Store::default()))
}

fn now_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn data_dir() -> PathBuf {
    std::env::var("ALGODHAN_DATA_DIR")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("data"))
}

fn clients_path() -> PathBuf {
    let dir = data_dir();
    if std::fs::create_dir_all(&dir).is_ok() {
        dir.join(CLIENTS_FILE)
    } else {
        std::env::temp_dir().join(CLIENTS_FILE)
    }
}

fn to_hex(bytes: &[u8]) -> String {
    const H: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        s.push(H[(b >> 4) as usize] as char);
        s.push(H[(b & 0x0f) as usize] as char);
    }
    s
}

/// Cryptographically strong random hex string. Refuses to fall back to a weak
/// source: if the OS CSPRNG fails we surface an error instead of issuing a
/// guessable secret.
fn rand_hex(nbytes: usize) -> Result<String, String> {
    let mut buf = vec![0u8; nbytes];
    getrandom::getrandom(&mut buf).map_err(|e| format!("csprng unavailable: {e}"))?;
    Ok(to_hex(&buf))
}

fn hash_token(token: &str) -> String {
    let digest = Sha256::digest(token.as_bytes());
    to_hex(digest.as_slice())
}

fn ct_eq_str(a: &str, b: &str) -> bool {
    let a = a.as_bytes();
    let b = b.as_bytes();
    if a.len() != b.len() {
        return false;
    }
    a.ct_eq(b).into()
}

fn env_truthy(name: &str) -> bool {
    std::env::var(name)
        .ok()
        .map(|v| {
            let v = v.trim().to_ascii_lowercase();
            matches!(v.as_str(), "1" | "true" | "yes" | "on")
        })
        .unwrap_or(false)
}

fn persist(clients: &[ClientRecord]) {
    persist_to(&clients_path(), clients);
}

fn persist_to(path: &std::path::Path, clients: &[ClientRecord]) {
    let body = json!({ "clients": clients });
    let bytes = match serde_json::to_vec_pretty(&body) {
        Ok(b) => b,
        Err(_) => return,
    };
    let tmp = path.with_extension("json.tmp");
    if std::fs::write(&tmp, &bytes).is_ok() {
        let _ = std::fs::rename(&tmp, path);
    }
}

fn load_from_disk() -> Vec<ClientRecord> {
    load_from_path(&clients_path())
}

fn load_from_path(path: &std::path::Path) -> Vec<ClientRecord> {
    let raw = match std::fs::read_to_string(path) {
        Ok(r) => r,
        Err(_) => return Vec::new(),
    };
    let parsed: Value = match serde_json::from_str(&raw) {
        Ok(v) => v,
        Err(_) => return Vec::new(),
    };
    let arr = parsed
        .get("clients")
        .cloned()
        .or_else(|| Some(parsed.clone()))
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();
    arr.into_iter()
        .filter_map(|v| serde_json::from_value::<ClientRecord>(v).ok())
        .filter(|c| !c.client_id.is_empty())
        .collect()
}

/// Load the allowlist once at startup. Safe to call multiple times.
pub fn init() {
    let mut s = store().lock().unwrap_or_else(|e| e.into_inner());
    if s.loaded {
        return;
    }
    s.clients = load_from_disk();
    s.loaded = true;
}

fn ensure_loaded(s: &mut Store) {
    if !s.loaded {
        s.clients = load_from_disk();
        s.loaded = true;
    }
}

/// True when a non-loopback peer must present a session to reach the API.
/// On by default the moment any enabled client is paired, or via
/// `ALGO_REQUIRE_CLIENT_AUTH=1` / `=0` to force either state.
pub fn auth_required() -> bool {
    if let Ok(v) = std::env::var("ALGO_REQUIRE_CLIENT_AUTH") {
        let v = v.trim().to_ascii_lowercase();
        if matches!(v.as_str(), "0" | "false" | "no" | "off") {
            return false;
        }
        if matches!(v.as_str(), "1" | "true" | "yes" | "on") {
            return true;
        }
    }
    let mut s = store().lock().unwrap_or_else(|e| e.into_inner());
    ensure_loaded(&mut s);
    s.clients.iter().any(|c| c.enabled)
}

fn admin_key() -> Option<String> {
    std::env::var("ALGO_ADMIN_KEY")
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

/// Admin gate: with a configured key the header must match it (constant time);
/// without one, only loopback may administer.
pub fn admin_authorized(headers: &HeaderMap, peer: Option<SocketAddr>) -> bool {
    if let Some(key) = admin_key() {
        return headers
            .get("x-admin-key")
            .and_then(|v| v.to_str().ok())
            .map(|v| ct_eq_str(v.trim(), &key))
            .unwrap_or(false);
    }
    peer.map(|p| p.ip().is_loopback()).unwrap_or(false)
}

fn prune_sessions(s: &mut Store) {
    let now = now_secs();
    s.sessions.retain(|_, v| v.expires_at > now);
    s.fails.retain(|_, b| now - b.window_start < FAIL_WINDOW_SECS);
}

fn locked(s: &Store, client_id: &str) -> bool {
    let now = now_secs();
    match s.fails.get(client_id) {
        Some(b) if now - b.window_start < FAIL_WINDOW_SECS => b.count >= MAX_FAILS,
        _ => false,
    }
}

fn record_fail(s: &mut Store, client_id: &str) {
    let now = now_secs();
    let b = s.fails.entry(client_id.to_string()).or_default();
    if now - b.window_start >= FAIL_WINDOW_SECS {
        b.window_start = now;
        b.count = 0;
    }
    b.count = b.count.saturating_add(1);
}

fn lookup<'a>(s: &'a Store, client_id: &str) -> Option<&'a ClientRecord> {
    s.clients.iter().find(|c| c.client_id == client_id)
}

/// Verify a pairing and mint a session. Returns `(session_token, ttl_secs)`.
fn verify_login(client_id: &str, access_token: &str) -> Result<(String, i64), (StatusCode, String)> {
    let mut s = store().lock().unwrap_or_else(|e| e.into_inner());
    ensure_loaded(&mut s);
    prune_sessions(&mut s);

    if locked(&s, client_id) {
        return Err((
            StatusCode::TOO_MANY_REQUESTS,
            "too many failed attempts, try again shortly".to_string(),
        ));
    }
    let enabled = s
        .clients
        .iter()
        .find(|c| c.client_id == client_id)
        .map(|c| c.enabled)
        .unwrap_or(false);
    if !enabled {
        record_fail(&mut s, client_id);
        return Err((StatusCode::UNAUTHORIZED, "invalid client credentials".to_string()));
    }
    let expected = lookup(&s, client_id).map(|c| c.token_sha256.clone()).unwrap_or_default();
    let got = hash_token(access_token);
    if !ct_eq_str(&got, &expected) {
        record_fail(&mut s, client_id);
        return Err((StatusCode::UNAUTHORIZED, "invalid client credentials".to_string()));
    }
    s.fails.remove(client_id);
    let token = rand_hex(32).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
    let expires_at = now_secs() + SESSION_TTL_SECS;
    s.sessions.insert(
        token.clone(),
        Session {
            client_id: client_id.to_string(),
            expires_at,
        },
    );
    Ok((token, SESSION_TTL_SECS))
}

/// Resolve a session token to its client id, pruning expired sessions first.
pub fn session_client(token: &str) -> Option<String> {
    if token.is_empty() {
        return None;
    }
    let mut s = store().lock().unwrap_or_else(|e| e.into_inner());
    ensure_loaded(&mut s);
    prune_sessions(&mut s);
    s.sessions.get(token).map(|v| v.client_id.clone())
}

fn drop_session(token: &str) {
    let mut s = store().lock().unwrap_or_else(|e| e.into_inner());
    s.sessions.remove(token);
}

/// Approve (or rotate) a client pairing. Only the hash of the token is stored.
pub fn add_client(client_id: &str, access_token: &str, label: &str) -> Result<Value, String> {
    let client_id = client_id.trim();
    let access_token = access_token.trim();
    if client_id.len() < MIN_CLIENT_ID_LEN {
        return Err(format!("client_id must be at least {MIN_CLIENT_ID_LEN} chars"));
    }
    if client_id.len() > 128 || !client_id.chars().all(|c| c.is_ascii_graphic()) {
        return Err("client_id must be <=128 printable ASCII chars".to_string());
    }
    if access_token.len() < MIN_TOKEN_LEN {
        return Err(format!("access_token must be at least {MIN_TOKEN_LEN} chars"));
    }
    let mut s = store().lock().unwrap_or_else(|e| e.into_inner());
    ensure_loaded(&mut s);
    let hash = hash_token(access_token);
    let now = now_secs();
    if let Some(existing) = s.clients.iter_mut().find(|c| c.client_id == client_id) {
        existing.token_sha256 = hash;
        existing.enabled = true;
        if !label.trim().is_empty() {
            existing.label = label.trim().to_string();
        }
    } else {
        s.clients.push(ClientRecord {
            client_id: client_id.to_string(),
            token_sha256: hash,
            label: label.trim().to_string(),
            enabled: true,
            created_at: now,
        });
    }
    // Any old sessions for this client are invalidated on a token rotation.
    let cid = client_id.to_string();
    s.sessions.retain(|_, v| v.client_id != cid);
    s.fails.remove(client_id);
    persist(&s.clients);
    Ok(json!({ "ok": true, "client_id": client_id }))
}

/// Issue a permanent client id with no token yet. The generator calls this so
/// the id exists on the server before the user's app registers its token.
/// Idempotent: an already-issued id is left untouched.
pub fn issue_client(client_id: &str, label: &str) -> Result<Value, String> {
    let client_id = client_id.trim();
    if client_id.len() < MIN_CLIENT_ID_LEN {
        return Err(format!("client_id must be at least {MIN_CLIENT_ID_LEN} chars"));
    }
    if client_id.len() > 128 || !client_id.chars().all(|c| c.is_ascii_graphic()) {
        return Err("client_id must be <=128 printable ASCII chars".to_string());
    }
    let mut s = store().lock().unwrap_or_else(|e| e.into_inner());
    ensure_loaded(&mut s);
    if s.clients.iter().any(|c| c.client_id == client_id) {
        return Ok(json!({ "ok": true, "client_id": client_id, "already_issued": true }));
    }
    s.clients.push(ClientRecord {
        client_id: client_id.to_string(),
        token_sha256: String::new(),
        label: label.trim().to_string(),
        enabled: true,
        created_at: now_secs(),
    });
    persist(&s.clients);
    Ok(json!({ "ok": true, "client_id": client_id, "already_issued": false }))
}

/// First-run registration: bind the client-generated access token to a
/// pre-issued client id. Only the hash is stored. Refuses to overwrite an
/// already-bound token so an id cannot be hijacked by re-registering.
pub fn register_token(client_id: &str, access_token: &str) -> Result<Value, String> {
    let client_id = client_id.trim();
    let access_token = access_token.trim();
    if client_id.is_empty() || client_id.len() > 128 {
        return Err("invalid client_id".to_string());
    }
    if access_token.len() < MIN_TOKEN_LEN {
        return Err(format!("access_token must be at least {MIN_TOKEN_LEN} chars"));
    }
    let mut s = store().lock().unwrap_or_else(|e| e.into_inner());
    ensure_loaded(&mut s);
    let rec = s
        .clients
        .iter_mut()
        .find(|c| c.client_id == client_id)
        .ok_or_else(|| "unknown client_id".to_string())?;
    if !rec.enabled {
        return Err("client is disabled".to_string());
    }
    if !rec.token_sha256.is_empty() {
        return Err("client already registered; ask the operator to reset it".to_string());
    }
    rec.token_sha256 = hash_token(access_token);
    persist(&s.clients);
    Ok(json!({ "ok": true, "client_id": client_id }))
}

/// Enable or disable a paired client (revocation never erases the record).
pub fn set_enabled(client_id: &str, enabled: bool) -> Result<Value, String> {
    let client_id = client_id.trim();
    let mut s = store().lock().unwrap_or_else(|e| e.into_inner());
    ensure_loaded(&mut s);
    let rec = s
        .clients
        .iter_mut()
        .find(|c| c.client_id == client_id)
        .ok_or_else(|| "unknown client_id".to_string())?;
    rec.enabled = enabled;
    if !enabled {
        let cid = client_id.to_string();
        s.sessions.retain(|_, v| v.client_id != cid);
    }
    persist(&s.clients);
    Ok(json!({ "ok": true, "client_id": client_id, "enabled": enabled }))
}

/// List paired clients (never leaks token material) plus live session counts.
pub fn list_json() -> Value {
    let clients: Vec<Value> = {
        let mut s = store().lock().unwrap_or_else(|e| e.into_inner());
        ensure_loaded(&mut s);
        prune_sessions(&mut s);
        let mut per_client: HashMap<String, usize> = HashMap::new();
        for sess in s.sessions.values() {
            *per_client.entry(sess.client_id.clone()).or_default() += 1;
        }
        s.clients
            .iter()
            .map(|c| {
                json!({
                    "client_id": c.client_id,
                    "label": c.label,
                    "enabled": c.enabled,
                    "created_at": c.created_at,
                    "sessions": per_client.get(&c.client_id).copied().unwrap_or(0),
                })
            })
            .collect()
        // The store guard is dropped here, before `auth_required()` takes it.
    };
    json!({
        "clients": clients,
        "auth_required": auth_required(),
        "admin_key_configured": admin_key().is_some(),
    })
}

fn peer_loopback(req: &Request<Body>) -> bool {
    req.extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map(|ConnectInfo(addr)| addr.ip().is_loopback())
        .unwrap_or(false)
}

fn token_from_headers(headers: &HeaderMap) -> Option<String> {
    if let Some(v) = headers.get(header::AUTHORIZATION).and_then(|v| v.to_str().ok()) {
        let v = v.trim();
        if let Some(t) = v.strip_prefix("Bearer ").or_else(|| v.strip_prefix("bearer ")) {
            let t = t.trim();
            if !t.is_empty() {
                return Some(t.to_string());
            }
        }
    }
    if let Some(c) = headers.get(header::COOKIE).and_then(|v| v.to_str().ok()) {
        for part in c.split(';') {
            let part = part.trim();
            if let Some(rest) = part.strip_prefix(&format!("{COOKIE_NAME}=")) {
                if !rest.is_empty() {
                    return Some(rest.to_string());
                }
            }
        }
    }
    None
}

fn request_is_https(headers: &HeaderMap) -> bool {
    headers
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        .map(|v| v.eq_ignore_ascii_case("https"))
        .unwrap_or(false)
}

fn session_cookie(token: &str, secure: bool) -> String {
    let secure = if secure { "; Secure" } else { "" };
    format!(
        "{COOKIE_NAME}={token}; Path=/; HttpOnly; SameSite=Lax; Max-Age={SESSION_TTL_SECS}{secure}"
    )
}

fn is_public_path(path: &str) -> bool {
    matches!(
        path,
        "/api/health"
            | "/api/client/login"
            | "/api/client/register"
            | "/api/client/me"
            | "/api/client/logout"
    ) || path.starts_with("/api/clients")
}

/// Middleware enforcing the session gate. Loopback peers and the static UI are
/// always allowed; only non-loopback API/WebSocket traffic needs a session.
pub async fn require_auth(mut req: Request<Body>, next: Next) -> Response {
    if req.method() == Method::OPTIONS {
        return next.run(req).await;
    }
    if !auth_required() {
        return next.run(req).await;
    }
    if peer_loopback(&req) {
        return next.run(req).await;
    }
    let path = req.uri().path().to_string();
    let needs_session = path == "/ws" || (path.starts_with("/api/") && !is_public_path(&path));
    if !needs_session {
        // The app shell (index.html) loads even before the browser has a
        // session: the in-app "Client Connect" tab and the client-app handoff
        // (`#clientconnect&cid=..&tok=..`) run the same-origin login that sets
        // the cookie. Only the data API/WebSocket below is gated.
        return next.run(req).await;
    }
    let token = token_from_headers(req.headers());
    let ok = token.as_deref().and_then(session_client).is_some();
    if ok {
        return next.run(req).await;
    }
    (
        StatusCode::UNAUTHORIZED,
        Json(json!({ "ok": false, "error": "authentication required" })),
    )
        .into_response()
}

#[derive(Deserialize)]
pub struct LoginReq {
    #[serde(default)]
    pub client_id: String,
    #[serde(default)]
    pub access_token: String,
}

pub async fn login(headers: HeaderMap, Json(req): Json<LoginReq>) -> Response {
    let client_id = req.client_id.trim().to_string();
    if client_id.is_empty() || req.access_token.trim().is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": "client_id and access_token required" })),
        )
            .into_response();
    }
    match verify_login(&client_id, req.access_token.trim()) {
        Ok((token, ttl)) => {
            let cookie = session_cookie(&token, request_is_https(&headers));
            (
                StatusCode::OK,
                [(header::SET_COOKIE, cookie)],
                Json(json!({
                    "ok": true,
                    "client_id": client_id,
                    "token": token,
                    "expires_in": ttl,
                })),
            )
                .into_response()
        }
        Err((code, msg)) => (code, Json(json!({ "ok": false, "error": msg }))).into_response(),
    }
}

pub async fn me(headers: HeaderMap) -> Response {
    let token = match token_from_headers(&headers) {
        Some(t) => t,
        None => {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "ok": false, "error": "no session" })),
            )
                .into_response()
        }
    };
    match session_client(&token) {
        Some(cid) => Json(json!({ "ok": true, "client_id": cid })).into_response(),
        None => (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "ok": false, "error": "invalid or expired session" })),
        )
            .into_response(),
    }
}

pub async fn logout(headers: HeaderMap) -> Response {
    if let Some(token) = token_from_headers(&headers) {
        drop_session(&token);
    }
    let clear = format!("{COOKIE_NAME}=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0");
    (
        StatusCode::OK,
        [(header::SET_COOKIE, clear)],
        Json(json!({ "ok": true })),
    )
        .into_response()
}

#[derive(Deserialize)]
pub struct AddReq {
    #[serde(default)]
    pub client_id: String,
    #[serde(default)]
    pub access_token: String,
    #[serde(default)]
    pub label: String,
}

#[derive(Deserialize)]
pub struct ToggleReq {
    #[serde(default)]
    pub client_id: String,
    #[serde(default)]
    pub enabled: Option<bool>,
}

pub async fn admin_list(
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
) -> Response {
    if !admin_authorized(&headers, Some(peer)) {
        return (StatusCode::FORBIDDEN, Json(json!({ "ok": false, "error": "admin only" })))
            .into_response();
    }
    Json(list_json()).into_response()
}

pub async fn admin_add(
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Json(req): Json<AddReq>,
) -> Response {
    if !admin_authorized(&headers, Some(peer)) {
        return (StatusCode::FORBIDDEN, Json(json!({ "ok": false, "error": "admin only" })))
            .into_response();
    }
    match add_client(&req.client_id, &req.access_token, &req.label) {
        Ok(v) => Json(v).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "ok": false, "error": e }))).into_response(),
    }
}

/// Public: a generated client app registers its self-generated access token
/// against its pre-issued client id. Only the hash is stored server-side.
pub async fn register(Json(req): Json<LoginReq>) -> Response {
    let client_id = req.client_id.trim().to_string();
    let token = req.access_token.trim().to_string();
    if client_id.is_empty() || token.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": "client_id and access_token required" })),
        )
            .into_response();
    }
    match register_token(&client_id, &token) {
        Ok(v) => Json(v).into_response(),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": e })),
        )
            .into_response(),
    }
}

/// Admin: pre-issue a permanent client id (no token yet) so a generated client
/// app can later bind its token to it.
pub async fn admin_issue(
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Json(req): Json<AddReq>,
) -> Response {
    if !admin_authorized(&headers, Some(peer)) {
        return (StatusCode::FORBIDDEN, Json(json!({ "ok": false, "error": "admin only" })))
            .into_response();
    }
    match issue_client(&req.client_id, &req.label) {
        Ok(v) => Json(v).into_response(),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "ok": false, "error": e })),
        )
            .into_response(),
    }
}

pub async fn admin_toggle(
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Json(req): Json<ToggleReq>,
) -> Response {
    if !admin_authorized(&headers, Some(peer)) {
        return (StatusCode::FORBIDDEN, Json(json!({ "ok": false, "error": "admin only" })))
            .into_response();
    }
    let enabled = req.enabled.unwrap_or(false);
    match set_enabled(&req.client_id, enabled) {
        Ok(v) => Json(v).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "ok": false, "error": e }))).into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rec(id: &str, token: &str) -> ClientRecord {
        ClientRecord {
            client_id: id.to_string(),
            token_sha256: hash_token(token),
            label: String::new(),
            enabled: true,
            created_at: now_secs(),
        }
    }

    #[test]
    fn token_hash_is_deterministic_and_not_raw() {
        let h = hash_token("supersecret-access-token");
        assert_eq!(h.len(), 64);
        assert_eq!(h, hash_token("supersecret-access-token"));
        assert_ne!(h, "supersecret-access-token");
    }

    #[test]
    fn rand_hex_has_expected_shape_and_varies() {
        let a = rand_hex(32).unwrap();
        let b = rand_hex(32).unwrap();
        assert_eq!(a.len(), 64);
        assert_ne!(a, b);
    }

    #[test]
    fn constant_time_compare_matches_only_equal() {
        assert!(ct_eq_str("abcdef", "abcdef"));
        assert!(!ct_eq_str("abcdef", "abcdeg"));
        assert!(!ct_eq_str("short", "longer"));
    }

    #[test]
    fn lookup_finds_only_known_enabled_client_hash() {
        let s = Store {
            clients: vec![rec("alg-abc123", "token-abcdefghijklmnopqrstuvwx")],
            ..Default::default()
        };
        let c = lookup(&s, "alg-abc123").expect("present");
        let got = hash_token("token-abcdefghijklmnopqrstuvwx");
        assert!(ct_eq_str(&got, &c.token_sha256));
        let bad = hash_token("wrong-token-0000000000000000");
        assert!(!ct_eq_str(&bad, &c.token_sha256));
        assert!(lookup(&s, "nope").is_none());
    }

    #[test]
    fn rate_bucket_locks_after_max_failures() {
        let mut s = Store::default();
        for _ in 0..MAX_FAILS {
            assert!(!locked(&s, "id"));
            record_fail(&mut s, "id");
        }
        assert!(locked(&s, "id"));
    }

    #[test]
    fn persistence_round_trips_records() {
        let dir = std::env::temp_dir().join(format!("algoclient-test-{}", rand_hex(6).unwrap()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join(CLIENTS_FILE);
        let clients = vec![rec("alg-roundtrip", "token-abcdefghijklmnopqrstuvwx")];
        persist_to(&path, &clients);
        let loaded = load_from_path(&path);
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].client_id, "alg-roundtrip");
        assert_eq!(loaded[0].token_sha256, clients[0].token_sha256);
        let _ = std::fs::remove_file(&path);
    }
}
