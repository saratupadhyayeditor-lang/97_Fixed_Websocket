//! algo-client-generator: the admin-side tool that produces per-user client
//! apps.
//!
//! It runs a small local page (127.0.0.1) with a "Generate Client" button. Each
//! click:
//!   1. mints a new *permanent* `client_id` (`alg-<32 hex>`),
//!   2. pre-issues it on the algo server (`POST /api/clients/issue`) so the id
//!      exists before the user's app registers its token,
//!   3. bundles the client app + `client.config.json` (client id + server URL)
//!      + a README into a per-user ZIP under an isolated output folder.
//!
//! The user receives the ZIP, runs `algo-client.exe` on their own Windows box and
//! presses "Generate Access Token" then "Connect". The client id never changes;
//! the access token is created and registered on the client's first run.

use serde::Deserialize;
use serde_json::{json, Value};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::time::Duration;

const HTML: &str = include_str!("generator.html");
/// The Windows client app, baked into the generator. Every generated ZIP ships
/// this exact double-clickable `algo-client.exe`, so the operator never has to
/// keep a separate client binary next to the generator.
const CLIENT_EXE_BYTES: &[u8] = include_bytes!("../embedded/algo-client.exe");

fn main() {
    if let Err(e) = run() {
        eprintln!("error: {e}");
        std::process::exit(1);
    }
}

fn run() -> Result<(), String> {
    let port = std::env::var("GEN_PORT")
        .ok()
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(47820);
    let listener = TcpListener::bind(("127.0.0.1", port))
        .map_err(|e| format!("cannot bind 127.0.0.1:{port}: {e}"))?;
    let url = format!("http://127.0.0.1:{port}/");
    println!("Client Generator running at {url}");
    println!("Output folder: {}", out_dir().display());
    open_browser(&url);
    for stream in listener.incoming() {
        match stream {
            Ok(s) => {
                std::thread::spawn(move || {
                    let _ = handle(s);
                });
            }
            Err(e) => eprintln!("accept error: {e}"),
        }
    }
    Ok(())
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

fn exe_dir() -> PathBuf {
    std::env::current_exe()
        .ok()
        .and_then(|p| p.parent().map(Path::to_path_buf))
        .unwrap_or_else(|| PathBuf::from("."))
}

fn out_dir() -> PathBuf {
    if let Ok(d) = std::env::var("OUT_DIR") {
        if !d.trim().is_empty() {
            return PathBuf::from(d);
        }
    }
    exe_dir().join("backup").join("client-apps")
}

fn default_server() -> String {
    std::env::var("ALGO_SERVER_URL")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "http://127.0.0.1:8080".to_string())
}

fn normalize_server(url: &str) -> String {
    let mut s = url.trim().to_string();
    while s.ends_with('/') {
        s.pop();
    }
    if s.is_empty() {
        default_server()
    } else {
        s
    }
}

fn readme(client_id: &str, server: &str) -> String {
    format!(
        "ALGO CLIENT APP\n===============\n\n\
Client ID (permanent): {client_id}\nServer:               {server}\n\n\
HOW TO USE\n----------\n\
1. Keep this folder together (algo-client.exe + client.config.json).\n\
2. Double-click algo-client.exe on Windows.\n\
3. In the page that opens, click \"Generate Access Token\".\n\
4. Then click \"Connect to Algo\" - the algo app opens in your browser.\n\n\
The Client ID never changes. If you ever reinstall, keep the same folder so the\n\
same ID and token are reused.\n"
    )
}

#[derive(Deserialize)]
struct GenerateReq {
    #[serde(default)]
    server: String,
    #[serde(default)]
    admin_key: String,
    #[serde(default)]
    label: String,
}

fn generate(req: &GenerateReq) -> Result<Value, String> {
    let server = normalize_server(&req.server);
    let client_id = format!("alg-{}", rand_hex(16)?);

    let http = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(20))
        .build()
        .map_err(|e| format!("http client: {e}"))?;
    let mut rb = http
        .post(format!("{server}/api/clients/issue"))
        .json(&json!({ "client_id": client_id, "label": req.label }));
    let key = req.admin_key.trim();
    if !key.is_empty() {
        rb = rb.header("x-admin-key", key);
    }
    let resp = rb
        .send()
        .map_err(|e| format!("server not reachable at {server}: {e}"))?;
    if !resp.status().is_success() {
        let code = resp.status();
        let txt = resp.text().unwrap_or_default();
        return Err(format!("server refused the id (HTTP {code}): {txt}"));
    }

    let exe_bytes = CLIENT_EXE_BYTES.to_vec();

    let out = out_dir();
    let cdir = out.join(&client_id);
    std::fs::create_dir_all(&cdir).map_err(|e| format!("mkdir {}: {e}", cdir.display()))?;

    let cfg = json!({
        "client_id": client_id,
        "access_token": null,
        "server_url": server,
        "label": req.label,
        "created_at": now_secs(),
        "permanent": true,
    });
    let cfg_bytes = serde_json::to_vec_pretty(&cfg).map_err(|e| e.to_string())?;
    let readme_text = readme(&client_id, &server);

    std::fs::write(cdir.join("algo-client.exe"), &exe_bytes)
        .map_err(|e| format!("write exe: {e}"))?;
    std::fs::write(cdir.join("client.config.json"), &cfg_bytes)
        .map_err(|e| format!("write config: {e}"))?;
    std::fs::write(cdir.join("README.txt"), readme_text.as_bytes())
        .map_err(|e| format!("write readme: {e}"))?;

    let exe_name = "algo-client.exe";
    let zip_path = out.join(format!("{client_id}.zip"));
    write_zip(
        &zip_path,
        &[
            (exe_name, exe_bytes),
            ("client.config.json", cfg_bytes),
            ("README.txt", readme_text.into_bytes()),
        ],
    )?;

    Ok(json!({
        "ok": true,
        "client_id": client_id,
        "server": server,
        "folder": cdir.display().to_string(),
        "zip": zip_path.display().to_string(),
        "download": format!("/download/{client_id}.zip"),
    }))
}

fn list_generated() -> Value {
    let out = out_dir();
    let mut items: Vec<Value> = Vec::new();
    if let Ok(rd) = std::fs::read_dir(&out) {
        let mut files: Vec<PathBuf> = rd
            .filter_map(|e| e.ok().map(|e| e.path()))
            .filter(|p| p.extension().map(|x| x == "zip").unwrap_or(false))
            .collect();
        files.sort();
        for p in files {
            let name = p.file_name().unwrap_or_default().to_string_lossy().to_string();
            let id = p.file_stem().unwrap_or_default().to_string_lossy().to_string();
            let size = std::fs::metadata(&p).map(|m| m.len()).unwrap_or(0);
            items.push(json!({
                "client_id": id,
                "zip": name,
                "size": size,
                "download": format!("/download/{name}"),
            }));
        }
    }
    json!({ "clients": items, "out_dir": out.display().to_string() })
}

fn handle(mut stream: TcpStream) -> Result<(), String> {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(15)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(15)));
    let (method, path, body) = read_request(&mut stream)?;

    if method == "GET" && (path == "/" || path == "/index.html") {
        let page = HTML.replace("{{SERVER}}", &default_server());
        return respond(&mut stream, "200 OK", "text/html; charset=utf-8", page.as_bytes());
    }
    if method == "GET" && path == "/api/list" {
        let json = list_generated().to_string();
        return respond(&mut stream, "200 OK", "application/json", json.as_bytes());
    }
    if method == "POST" && path == "/api/generate" {
        let req: GenerateReq = match serde_json::from_slice(&body) {
            Ok(r) => r,
            Err(e) => {
                let msg = json!({ "ok": false, "error": format!("bad request: {e}") }).to_string();
                return respond(&mut stream, "400 Bad Request", "application/json", msg.as_bytes());
            }
        };
        let msg = match generate(&req) {
            Ok(v) => v,
            Err(e) => json!({ "ok": false, "error": e }),
        };
        let status = if msg.get("ok").and_then(|v| v.as_bool()).unwrap_or(false) {
            "200 OK"
        } else {
            "400 Bad Request"
        };
        return respond(&mut stream, status, "application/json", msg.to_string().as_bytes());
    }
    if method == "GET" {
        if let Some(rest) = path.strip_prefix("/download/") {
            let name = rest.replace("%20", " ").replace("%2F", "");
            let safe = !name.contains('/') && !name.contains("..") && name.ends_with(".zip");
            let file = out_dir().join(&name);
            if safe && file.is_file() {
                let bytes = std::fs::read(&file).map_err(|e| e.to_string())?;
                let mut stream2 = stream;
                let header = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/zip\r\nContent-Length: {}\r\nContent-Disposition: attachment; filename=\"{}\"\r\nConnection: close\r\n\r\n",
                    bytes.len(), name
                );
                stream2.write_all(header.as_bytes()).map_err(|e| e.to_string())?;
                stream2.write_all(&bytes).map_err(|e| e.to_string())?;
                return Ok(());
            }
        }
    }

    respond(&mut stream, "404 Not Found", "text/plain", b"not found")
}

fn respond(stream: &mut TcpStream, status: &str, ctype: &str, body: &[u8]) -> Result<(), String> {
    let header = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(header.as_bytes()).map_err(|e| e.to_string())?;
    stream.write_all(body).map_err(|e| e.to_string())?;
    let _ = stream.flush();
    Ok(())
}

fn find_sub(hay: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() || hay.len() < needle.len() {
        return None;
    }
    hay.windows(needle.len()).position(|w| w == needle)
}

fn read_request(stream: &mut TcpStream) -> Result<(String, String, Vec<u8>), String> {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 8192];
    let head_end;
    loop {
        let n = stream.read(&mut tmp).map_err(|e| e.to_string())?;
        if n == 0 {
            return Err("client closed before headers".into());
        }
        buf.extend_from_slice(&tmp[..n]);
        if let Some(pos) = find_sub(&buf, b"\r\n\r\n") {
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

fn open_browser(url: &str) {
    #[cfg(target_os = "windows")]
    {
        let _ = std::process::Command::new("cmd").args(["/C", "start", "", url]).spawn();
    }
    #[cfg(target_os = "macos")]
    {
        let _ = std::process::Command::new("open").arg(url).spawn();
    }
    #[cfg(all(unix, not(target_os = "macos")))]
    {
        let _ = std::process::Command::new("xdg-open").arg(url).spawn();
    }
}

// ---- minimal stored-ZIP writer (no external crate) ----

fn crc32(data: &[u8]) -> u32 {
    let mut crc: u32 = 0xFFFF_FFFF;
    for &b in data {
        crc ^= b as u32;
        for _ in 0..8 {
            let mask = 0u32.wrapping_sub(crc & 1);
            crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
        }
    }
    !crc
}

fn push_u16(v: &mut Vec<u8>, x: u16) {
    v.extend_from_slice(&x.to_le_bytes());
}
fn push_u32(v: &mut Vec<u8>, x: u32) {
    v.extend_from_slice(&x.to_le_bytes());
}

fn write_zip(path: &Path, entries: &[(&str, Vec<u8>)]) -> Result<(), String> {
    let mut out: Vec<u8> = Vec::new();
    let mut central: Vec<u8> = Vec::new();
    for (name, data) in entries {
        let name_b = name.as_bytes();
        let crc = crc32(data);
        let size = data.len() as u32;
        let offset = out.len() as u32;

        push_u32(&mut out, 0x0403_4b50);
        push_u16(&mut out, 20);
        push_u16(&mut out, 0);
        push_u16(&mut out, 0);
        push_u16(&mut out, 0);
        push_u16(&mut out, 0);
        push_u32(&mut out, crc);
        push_u32(&mut out, size);
        push_u32(&mut out, size);
        push_u16(&mut out, name_b.len() as u16);
        push_u16(&mut out, 0);
        out.extend_from_slice(name_b);
        out.extend_from_slice(data);

        push_u32(&mut central, 0x0201_4b50);
        push_u16(&mut central, 20);
        push_u16(&mut central, 20);
        push_u16(&mut central, 0);
        push_u16(&mut central, 0);
        push_u16(&mut central, 0);
        push_u16(&mut central, 0);
        push_u32(&mut central, crc);
        push_u32(&mut central, size);
        push_u32(&mut central, size);
        push_u16(&mut central, name_b.len() as u16);
        push_u16(&mut central, 0);
        push_u16(&mut central, 0);
        push_u16(&mut central, 0);
        push_u16(&mut central, 0);
        push_u32(&mut central, 0);
        push_u32(&mut central, offset);
        central.extend_from_slice(name_b);
    }
    let cd_offset = out.len() as u32;
    let cd_size = central.len() as u32;
    out.extend_from_slice(&central);
    push_u32(&mut out, 0x0605_4b50);
    push_u16(&mut out, 0);
    push_u16(&mut out, 0);
    push_u16(&mut out, entries.len() as u16);
    push_u16(&mut out, entries.len() as u16);
    push_u32(&mut out, cd_size);
    push_u32(&mut out, cd_offset);
    push_u16(&mut out, 0);
    std::fs::write(path, out).map_err(|e| format!("write zip {}: {e}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hex_is_lowercase_fixed_width() {
        assert_eq!(to_hex(&[0x00, 0x0f, 0xa5, 0xff]), "000fa5ff");
    }

    #[test]
    fn rand_hex_shape() {
        let a = rand_hex(16).unwrap();
        assert_eq!(a.len(), 32);
    }

    #[test]
    fn server_normalization() {
        assert_eq!(normalize_server("http://h:1/// "), "http://h:1");
    }

    #[test]
    fn crc32_known_value() {
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
    }

    #[test]
    fn zip_has_signatures() {
        let dir = std::env::temp_dir().join(format!("crczip-{}", rand_hex(6).unwrap()));
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join("t.zip");
        write_zip(&p, &[("a.txt", b"hello".to_vec())]).unwrap();
        let bytes = std::fs::read(&p).unwrap();
        assert_eq!(&bytes[0..4], &[0x50, 0x4b, 0x03, 0x04]);
        assert_eq!(&bytes[bytes.len() - 22..bytes.len() - 18], &[0x50, 0x4b, 0x05, 0x06]);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
