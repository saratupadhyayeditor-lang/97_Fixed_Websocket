//! algo-client: the per-installation client app + generator for the algo server.
//!
//! Security model (pairs with `algo-server`'s `client_auth` module):
//!   * `generate` lays down a client folder with a permanent, unique `client_id`.
//!   * `run` creates a high-entropy `access_token` on first use and keeps it.
//!   * The operator approves the pairing on the server (admin API) with the
//!     `client_id` + `access_token`; the server stores only the token's SHA-256.
//!   * `run` / `login` verify the pairing against the server and obtain a
//!     short-lived session token. Nothing is ever sent to any third party.
//!
//! The client id is permanent (never regenerated once written). The access token
//! is generated locally and can be rotated by deleting it and running again.

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::time::Duration;

const CONFIG_FILE: &str = "client.config.json";
const SESSION_FILE: &str = "client.session.json";
const README_FILE: &str = "PAIRING.txt";
const DEFAULT_TIMEOUT_SECS: u64 = 15;
const CLIENT_HTML: &str = include_str!("client.html");

#[derive(Serialize, Deserialize, Clone)]
struct Config {
    client_id: String,
    #[serde(default)]
    access_token: Option<String>,
    #[serde(default)]
    server_url: String,
    #[serde(default)]
    label: String,
    #[serde(default)]
    created_at: i64,
    /// The id is permanent for this installation; kept explicit for clarity.
    #[serde(default = "default_true")]
    permanent: bool,
}

fn default_true() -> bool {
    true
}

#[derive(Serialize, Deserialize)]
struct Session {
    token: String,
    expires_in: i64,
    obtained_at: i64,
    server_url: String,
}

fn now_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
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

fn rand_hex(nbytes: usize) -> Result<String, String> {
    let mut buf = vec![0u8; nbytes];
    getrandom::getrandom(&mut buf).map_err(|e| format!("csprng unavailable: {e}"))?;
    Ok(to_hex(&buf))
}

fn print_usage() {
    println!(
        r#"algo-client {ver}

 USAGE:
  algo-client
      Open the client page (buttons: Generate Access Token, Connect to Algo).

  algo-client ui [--dir <folder>]
      Same as above, for a specific client folder.

  algo-client generate --out <folder> [--server <url>] [--label <text>]
      Create a client folder with a permanent, unique client id and the app.

  algo-client run [--dir <folder>] [--no-open] [--no-login]
      Generate the access token on first use, print the pairing values and,
      if a server URL is set, verify the pairing and open the login page.

  algo-client login [--dir <folder>]
      Verify the pairing against the server and save a session token.

  algo-client show [--dir <folder>]
      Print the client id, access token and server URL.

  algo-client --help
"#,
        ver = env!("CARGO_PKG_VERSION")
    );
}

fn parse_flag(args: &[String], name: &str) -> Option<String> {
    let mut it = args.iter();
    while let Some(a) = it.next() {
        if a == name {
            return it.next().cloned();
        }
        if let Some(rest) = a.strip_prefix(&format!("{name}=")) {
            return Some(rest.to_string());
        }
    }
    None
}

fn has_flag(args: &[String], name: &str) -> bool {
    args.iter().any(|a| a == name)
}

/// Default folder: the directory the executable lives in (so a generated client
/// folder is self-contained), falling back to the current directory.
fn resolve_dir(args: &[String]) -> PathBuf {
    if let Some(d) = parse_flag(args, "--dir") {
        return PathBuf::from(d);
    }
    std::env::current_exe()
        .ok()
        .and_then(|p| p.parent().map(Path::to_path_buf))
        .unwrap_or_else(|| PathBuf::from("."))
}

fn config_path(dir: &Path) -> PathBuf {
    dir.join(CONFIG_FILE)
}

fn load_config(dir: &Path) -> Result<Config, String> {
    let raw = std::fs::read_to_string(config_path(dir))
        .map_err(|e| format!("cannot read {}: {e}", config_path(dir).display()))?;
    serde_json::from_str(&raw).map_err(|e| format!("invalid client config: {e}"))
}

fn save_config(dir: &Path, cfg: &Config) -> Result<(), String> {
    let bytes = serde_json::to_vec_pretty(cfg).map_err(|e| e.to_string())?;
    let path = config_path(dir);
    let tmp = path.with_extension("json.tmp");
    std::fs::write(&tmp, &bytes).map_err(|e| format!("write {}: {e}", tmp.display()))?;
    std::fs::rename(&tmp, &path).map_err(|e| format!("save {}: {e}", path.display()))?;
    restrict_permissions(&path);
    Ok(())
}

#[cfg(unix)]
fn restrict_permissions(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
}

#[cfg(not(unix))]
fn restrict_permissions(_path: &Path) {}

fn write_text(path: &Path, body: &str) -> Result<(), String> {
    std::fs::write(path, body).map_err(|e| format!("write {}: {e}", path.display()))
}

fn pairing_guide(cfg: &Config, token: &str) -> String {
    let server = if cfg.server_url.trim().is_empty() {
        "http://YOUR-VPS:8080".to_string()
    } else {
        cfg.server_url.trim_end_matches('/').to_string()
    };
    format!(
        "algo-client pairing\n===================\n\n\
CLIENT ID (permanent, never changes for this install):\n  {cid}\n\n\
ACCESS TOKEN (generate/rotate by deleting it and re-running):\n  {tok}\n\n\
Approve this client on the algo server. Either paste both values into the\n\
server's admin panel, or run on the server host (no admin key needed from\n\
loopback):\n\n\
  curl -X POST {server}/api/clients \\\n    -H 'content-type: application/json' \\\n    -d '{{\"client_id\":\"{cid}\",\"access_token\":\"{tok}\",\"label\":\"{label}\"}}'\n\n\
If the server sets ALGO_ADMIN_KEY, add:  -H 'x-admin-key: YOUR_ADMIN_KEY'\n\n\
Then verify from this folder:\n  algo-client login\n\n\
Keep this file private. Anyone with the access token can pair as this client.\n",
        cid = cfg.client_id,
        tok = token,
        server = server,
        label = cfg.label,
    )
}

fn cmd_generate(args: &[String]) -> Result<(), String> {
    let out = parse_flag(args, "--out")
        .ok_or_else(|| "generate requires --out <folder>".to_string())?;
    let dir = PathBuf::from(out);
    std::fs::create_dir_all(&dir).map_err(|e| format!("create {}: {e}", dir.display()))?;

    let cid = format!("alg-{}", rand_hex(16)?);
    let server = parse_flag(args, "--server").unwrap_or_default();
    let label = parse_flag(args, "--label").unwrap_or_default();
    let cfg = Config {
        client_id: cid.clone(),
        access_token: None,
        server_url: server.trim().trim_end_matches('/').to_string(),
        label,
        created_at: now_secs(),
        permanent: true,
    };
    save_config(&dir, &cfg)?;

    // Copy this executable in so the folder is a ready-to-run client app.
    let exe_name = if cfg!(windows) {
        "algo-client.exe"
    } else {
        "algo-client"
    };
    let dest = dir.join(exe_name);
    match std::env::current_exe() {
        Ok(src) => {
            if src != dest {
                if let Err(e) = std::fs::copy(&src, &dest) {
                    eprintln!("warning: could not copy app into folder: {e}");
                }
            }
        }
        Err(e) => eprintln!("warning: could not locate own executable: {e}"),
    }

    write_text(
        &dir.join(README_FILE),
        &format!(
            "Generated client app.\n\nPermanent client id:\n  {cid}\n\n\
The access token is created on first run of '{exe_name}' (or 'algo-client run').\n\
Run it, then pair this client on the algo server using the printed values.\n"
        ),
    )?;

    println!("client folder : {}", dir.display());
    println!("client id     : {cid}  (permanent, do not edit)");
    println!("next          : run the app in that folder to generate the access token");
    Ok(())
}

fn ensure_token(dir: &Path) -> Result<(Config, String), String> {
    let mut cfg = load_config(dir)?;
    if let Some(tok) = cfg.access_token.clone().filter(|t| !t.is_empty()) {
        return Ok((cfg, tok));
    }
    let token = rand_hex(32)?;
    cfg.access_token = Some(token.clone());
    save_config(dir, &cfg)?;
    println!("generated a new access token for {} (saved locally)", cfg.client_id);
    Ok((cfg, token))
}

fn normalize_server(raw: &str) -> String {
    raw.trim().trim_end_matches('/').to_string()
}

fn do_login(cfg: &Config, token: &str) -> Result<Session, String> {
    let base = normalize_server(&cfg.server_url);
    if base.is_empty() {
        return Err("no server URL (run with --server <url> or edit client.config.json)".to_string());
    }
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(DEFAULT_TIMEOUT_SECS))
        .build()
        .map_err(|e| format!("http client: {e}"))?;
    let resp = client
        .post(format!("{base}/api/client/login"))
        .json(&json!({ "client_id": cfg.client_id, "access_token": token }))
        .send()
        .map_err(|e| format!("request failed: {e}"))?;
    let status = resp.status();
    let body: Value = resp.json().unwrap_or_else(|_| json!({}));
    if !status.is_success() {
        let msg = body
            .get("error")
            .and_then(|v| v.as_str())
            .unwrap_or("login rejected");
        return Err(format!("HTTP {status}: {msg} (is this client approved on the server?)"));
    }
    let sess_token = body
        .get("token")
        .and_then(|v| v.as_str())
        .ok_or_else(|| "server did not return a session token".to_string())?
        .to_string();
    let expires_in = body.get("expires_in").and_then(|v| v.as_i64()).unwrap_or(0);
    Ok(Session {
        token: sess_token,
        expires_in,
        obtained_at: now_secs(),
        server_url: base,
    })
}

fn save_session(dir: &Path, sess: &Session) {
    if let Ok(bytes) = serde_json::to_vec_pretty(sess) {
        let path = dir.join(SESSION_FILE);
        if std::fs::write(&path, bytes).is_ok() {
            restrict_permissions(&path);
        }
    }
}

fn open_url(url: &str) {
    #[cfg(target_os = "windows")]
    let _ = std::process::Command::new("cmd")
        .args(["/C", "start", "", url])
        .spawn();
    #[cfg(target_os = "macos")]
    let _ = std::process::Command::new("open").arg(url).spawn();
    #[cfg(all(unix, not(target_os = "macos")))]
    let _ = std::process::Command::new("xdg-open").arg(url).spawn();
}

fn print_pairing(cfg: &Config, token: &str) {
    println!();
    println!("=================== PAIRING VALUES ===================");
    println!("client id    : {}", cfg.client_id);
    println!("access token : {token}");
    println!("server url   : {}", normalize_server(&cfg.server_url));
    println!("=====================================================");
    println!("Approve these on the algo server before connecting.");
    println!();
}

fn cmd_run(args: &[String]) -> Result<(), String> {
    let dir = resolve_dir(args);
    let (cfg, token) = ensure_token(&dir)?;
    write_text(&dir.join(README_FILE), &pairing_guide(&cfg, &token))?;
    print_pairing(&cfg, &token);

    let mut logged_in = false;
    if !has_flag(args, "--no-login") && !normalize_server(&cfg.server_url).is_empty() {
        match do_login(&cfg, &token) {
            Ok(sess) => {
                save_session(&dir, &sess);
                logged_in = true;
                println!(
                    "paired OK - session token acquired (valid {}s), saved to {}",
                    sess.expires_in, SESSION_FILE
                );
            }
            Err(e) => {
                println!("not paired yet: {e}");
                println!("-> approve the client on the server, then run: algo-client login");
            }
        }
    }

    if logged_in && !has_flag(args, "--no-open") && !normalize_server(&cfg.server_url).is_empty() {
        let url = format!(
            "{}/app-login.html?cid={}",
            normalize_server(&cfg.server_url),
            cfg.client_id
        );
        println!("opening login page: {url}");
        open_url(&url);
    }
    Ok(())
}

fn cmd_login(args: &[String]) -> Result<(), String> {
    let dir = resolve_dir(args);
    let (cfg, token) = ensure_token(&dir)?;
    match do_login(&cfg, &token) {
        Ok(sess) => {
            save_session(&dir, &sess);
            println!("OK - paired with {} ({})", sess.server_url, cfg.client_id);
            println!("session saved; valid for {}s", sess.expires_in);
            Ok(())
        }
        Err(e) => Err(e),
    }
}

fn cmd_show(args: &[String]) -> Result<(), String> {
    let dir = resolve_dir(args);
    let (cfg, token) = ensure_token(&dir)?;
    print_pairing(&cfg, &token);
    println!("config : {}", config_path(&dir).display());
    Ok(())
}

fn register_token_remote(cfg: &Config, token: &str) -> Result<(), String> {
    let base = normalize_server(&cfg.server_url);
    if base.is_empty() {
        return Err("no server URL set in client.config.json".to_string());
    }
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(DEFAULT_TIMEOUT_SECS))
        .build()
        .map_err(|e| format!("http client: {e}"))?;
    let resp = client
        .post(format!("{base}/api/client/register"))
        .json(&json!({ "client_id": cfg.client_id, "access_token": token }))
        .send()
        .map_err(|e| format!("request failed: {e}"))?;
    let status = resp.status();
    let body: Value = resp.json().unwrap_or_else(|_| json!({}));
    if status.is_success() {
        return Ok(());
    }
    let msg = body
        .get("error")
        .and_then(|v| v.as_str())
        .unwrap_or("register rejected");
    if msg.to_ascii_lowercase().contains("already registered") {
        return Ok(());
    }
    Err(format!("HTTP {status}: {msg}"))
}

fn find_subseq(hay: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() || hay.len() < needle.len() {
        return None;
    }
    hay.windows(needle.len()).position(|w| w == needle)
}

fn read_http_request(stream: &mut TcpStream) -> Result<(String, String, Vec<u8>), String> {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 8192];
    let head_end;
    loop {
        let n = stream.read(&mut tmp).map_err(|e| e.to_string())?;
        if n == 0 {
            return Err("client closed before headers".into());
        }
        buf.extend_from_slice(&tmp[..n]);
        if let Some(pos) = find_subseq(&buf, b"\r\n\r\n") {
            head_end = pos;
            break;
        }
        if buf.len() > 256 * 1024 {
            return Err("request headers too large".into());
        }
    }
    let head = String::from_utf8_lossy(&buf[..head_end]).to_string();
    let mut cl = 0usize;
    for line in head.lines().skip(1) {
        if let Some((k, v)) = line.split_once(':') {
            if k.eq_ignore_ascii_case("content-length") {
                cl = v.trim().parse().unwrap_or(0);
            }
        }
    }
    let body_start = head_end + 4;
    while buf.len() < body_start + cl {
        let n = stream.read(&mut tmp).map_err(|e| e.to_string())?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&tmp[..n]);
        if buf.len() > 8 * 1024 * 1024 {
            return Err("request body too large".into());
        }
    }
    let end = (body_start + cl).min(buf.len());
    let body = buf[body_start..end].to_vec();
    let mut parts = head.lines().next().unwrap_or("").split_whitespace();
    let method = parts.next().unwrap_or("").to_string();
    let path = parts.next().unwrap_or("/").to_string();
    Ok((method, path, body))
}

fn http_respond(stream: &mut TcpStream, status: &str, ctype: &str, body: &[u8]) -> Result<(), String> {
    let header = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(header.as_bytes()).map_err(|e| e.to_string())?;
    stream.write_all(body).map_err(|e| e.to_string())?;
    let _ = stream.flush();
    Ok(())
}

fn url_encode(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => out.push(b as char),
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

fn handle_ui_conn(mut stream: TcpStream, dir: PathBuf) -> Result<(), String> {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(15)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(15)));
    let (method, path, _body) = read_http_request(&mut stream)?;

    if method == "GET" && (path == "/" || path == "/index.html") {
        return http_respond(&mut stream, "200 OK", "text/html; charset=utf-8", CLIENT_HTML.as_bytes());
    }
    if method == "GET" && path == "/api/state" {
        let out = match load_config(&dir) {
            Ok(cfg) => json!({
                "ok": true,
                "client_id": cfg.client_id,
                "has_token": cfg.access_token.as_deref().map(|t| !t.is_empty()).unwrap_or(false),
                "server_url": cfg.server_url,
                "label": cfg.label,
            }),
            Err(e) => json!({ "ok": false, "error": e }),
        };
        return http_respond(&mut stream, "200 OK", "application/json", out.to_string().as_bytes());
    }
    if method == "POST" && path == "/api/generate" {
        let out = match ensure_token(&dir) {
            Ok((cfg, token)) => match register_token_remote(&cfg, &token) {
                Ok(()) => json!({ "ok": true, "client_id": cfg.client_id, "token": token, "registered": true }),
                Err(e) => json!({ "ok": false, "error": e }),
            },
            Err(e) => json!({ "ok": false, "error": e }),
        };
        let ok = out.get("ok").and_then(|v| v.as_bool()).unwrap_or(false);
        let status = if ok { "200 OK" } else { "400 Bad Request" };
        return http_respond(&mut stream, status, "application/json", out.to_string().as_bytes());
    }
    if method == "POST" && path == "/api/connect" {
        let result = (|| -> Result<Value, String> {
            let (cfg, token) = ensure_token(&dir)?;
            // Register on first use; ignore "already registered".
            let _ = register_token_remote(&cfg, &token);
            let base = normalize_server(&cfg.server_url);
            if base.is_empty() {
                return Err("no server URL set in client.config.json".to_string());
            }
            // Prove the pairing works before handing off to the browser.
            do_login(&cfg, &token)?;
            let url = format!(
                "{base}/#clientconnect&cid={}&tok={}",
                url_encode(&cfg.client_id),
                url_encode(&token)
            );
            Ok(json!({ "ok": true, "url": url }))
        })();
        let out = match result {
            Ok(v) => v,
            Err(e) => json!({ "ok": false, "error": e }),
        };
        let ok = out.get("ok").and_then(|v| v.as_bool()).unwrap_or(false);
        let status = if ok { "200 OK" } else { "400 Bad Request" };
        return http_respond(&mut stream, status, "application/json", out.to_string().as_bytes());
    }
    http_respond(&mut stream, "404 Not Found", "text/plain", b"not found")
}

fn cmd_ui(args: &[String]) -> Result<(), String> {
    let dir = resolve_dir(args);
    if let Err(e) = load_config(&dir) {
        return Err(format!(
            "{e}\n(is folder me client.config.json hona chahiye - generated client app use karein)"
        ));
    }
    let port = std::env::var("CLIENT_PORT")
        .ok()
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(47821);
    let listener = TcpListener::bind(("127.0.0.1", port))
        .map_err(|e| format!("cannot bind 127.0.0.1:{port}: {e}"))?;
    let url = format!("http://127.0.0.1:{port}/");
    println!("Client app running at {url}");
    open_url(&url);
    for stream in listener.incoming() {
        if let Ok(s) = stream {
            let d = dir.clone();
            std::thread::spawn(move || {
                let _ = handle_ui_conn(s, d);
            });
        }
    }
    Ok(())
}

fn run() -> Result<(), String> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let cmd = args.first().map(String::as_str).unwrap_or("");
    match cmd {
        "generate" | "gen" => cmd_generate(&args),
        "run" => cmd_run(&args),
        "ui" => cmd_ui(&args),
        "login" => cmd_login(&args),
        "show" | "info" => cmd_show(&args),
        "" => cmd_ui(&args),
        "-h" | "--help" | "help" => {
            print_usage();
            Ok(())
        }
        other => {
            eprintln!("unknown command: {other}");
            print_usage();
            Err("unknown command".to_string())
        }
    }
}

fn main() {
    if let Err(e) = run() {
        eprintln!("error: {e}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hex_encoding_is_lowercase_and_fixed_width() {
        assert_eq!(to_hex(&[0x00, 0x0f, 0xa5, 0xff]), "000fa5ff");
    }

    #[test]
    fn rand_hex_is_high_entropy_and_unique() {
        let a = rand_hex(32).unwrap();
        let b = rand_hex(32).unwrap();
        assert_eq!(a.len(), 64);
        assert_ne!(a, b);
    }

    #[test]
    fn server_url_normalizes_trailing_slashes() {
        assert_eq!(normalize_server(" http://host:8080/ "), "http://host:8080");
        assert_eq!(normalize_server("https://x///"), "https://x");
    }

    #[test]
    fn pairing_guide_contains_the_secrets() {
        let cfg = Config {
            client_id: "alg-abc".into(),
            access_token: None,
            server_url: "http://h:1".into(),
            label: "lbl".into(),
            created_at: 0,
            permanent: true,
        };
        let g = pairing_guide(&cfg, "tok-123");
        assert!(g.contains("alg-abc"));
        assert!(g.contains("tok-123"));
        assert!(g.contains("http://h:1/api/clients"));
    }

    #[test]
    fn config_round_trips_and_keeps_permanent_default() {
        let dir = std::env::temp_dir().join(format!("algoclient-cfg-{}", rand_hex(6).unwrap()));
        std::fs::create_dir_all(&dir).unwrap();
        let cfg = Config {
            client_id: "alg-perm".into(),
            access_token: Some("tok".into()),
            server_url: "http://h:1".into(),
            label: "x".into(),
            created_at: 42,
            permanent: true,
        };
        save_config(&dir, &cfg).unwrap();
        let back = load_config(&dir).unwrap();
        assert_eq!(back.client_id, "alg-perm");
        assert_eq!(back.access_token.as_deref(), Some("tok"));
        assert!(back.permanent);
        // A config written without `permanent` defaults to true.
        let minimal = r#"{"client_id":"alg-y","access_token":null,"server_url":""}"#;
        std::fs::write(dir.join(CONFIG_FILE), minimal).unwrap();
        assert!(load_config(&dir).unwrap().permanent);
        let _ = std::fs::remove_file(dir.join(CONFIG_FILE));
    }
}

