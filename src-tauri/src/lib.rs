//! Gamerz — jembatan Muse <-> Roblox Studio (Mac).
//!
//! Bridge HTTP lokal (port 8765, bind localhost + alamat tailnet bila
//! ada) menerima JSON-RPC MCP dari Muse lewat Tailscale, lalu
//! meneruskannya ke proses StudioMCP bawaan Roblox Studio lewat
//! stdio. Wajib token. Token tidak pernah masuk log/activity feed.

use serde::Serialize;
use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{IpAddr, Ipv4Addr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{channel, Receiver};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tauri::Manager;

pub const BRIDGE_PORT: u16 = 8765;
const STUDIO_APP: &str = "/Applications/RobloxStudio.app";
const STUDIO_MCP: &str = "/Applications/RobloxStudio.app/Contents/MacOS/StudioMCP";
const MCP_TIMEOUT: Duration = Duration::from_secs(60);
const TEST_TIMEOUT: Duration = Duration::from_secs(20);

// ---------------------------------------------------------------- helpers

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// Token acak 64 hex dari /dev/urandom (fallback: waktu+pid, hanya bila
/// urandom tidak terbaca — di macOS selalu ada).
fn generate_token() -> String {
    let mut buf = [0u8; 32];
    if let Ok(mut f) = std::fs::File::open("/dev/urandom") {
        if f.read_exact(&mut buf).is_ok() {
            return buf.iter().map(|b| format!("{b:02x}")).collect();
        }
    }
    let seed = now_secs() ^ ((std::process::id() as u64) << 32);
    let mut x = seed | 1;
    buf.iter()
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            format!("{:02x}", (x & 0xff) as u8)
        })
        .collect()
}

/// Perbandingan token yang tidak berhenti di beda pertama.
fn token_matches(given: &str, expected: &str) -> bool {
    let (a, b) = (given.as_bytes(), expected.as_bytes());
    if a.len() != b.len() || expected.is_empty() {
        return false;
    }
    let mut diff = 0u8;
    for i in 0..a.len() {
        diff |= a[i] ^ b[i];
    }
    diff == 0
}

/// Ambil token dari header Authorization: Bearer / X-API-Key.
fn token_from_headers(headers: &[(String, String)]) -> Option<String> {
    for (name, value) in headers {
        if name.eq_ignore_ascii_case("authorization") {
            let v = value.trim();
            if let Some(rest) = v.strip_prefix("Bearer ").or_else(|| v.strip_prefix("bearer ")) {
                return Some(rest.trim().to_string());
            }
        }
        if name.eq_ignore_ascii_case("x-api-key") {
            return Some(value.trim().to_string());
        }
    }
    None
}

/// 100.64.0.0/10 = rentang CGNAT yang dipakai Tailscale.
fn is_tailnet_ip(ip: Ipv4Addr) -> bool {
    let o = ip.octets();
    o[0] == 100 && (64..=127).contains(&o[1])
}

fn parse_ipv4s(text: &str) -> Vec<Ipv4Addr> {
    let mut out = Vec::new();
    for tok in text.split(|c: char| !(c.is_ascii_digit() || c == '.')) {
        if let Ok(ip) = tok.parse::<Ipv4Addr>() {
            if !out.contains(&ip) {
                out.push(ip);
            }
        }
    }
    out
}

fn jsonrpc_error(id: Value, code: i64, message: &str) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": message}})
}

/// Nama tool untuk activity feed (tanpa isi script/argumen).
fn activity_label(req: &Value) -> String {
    let method = req.get("method").and_then(Value::as_str).unwrap_or("?");
    if method == "tools/call" {
        if let Some(name) = req
            .get("params")
            .and_then(|p| p.get("name"))
            .and_then(Value::as_str)
        {
            return format!("tools/call · {name}");
        }
    }
    method.to_string()
}

// ---------------------------------------------------------------- state

#[derive(Clone, Serialize)]
struct Activity {
    at: u64,
    label: String,
    status: String, // "ok" | "error" | "ditolak"
    duration_ms: u64,
    source: String, // "lokal" | "tailnet"
}

struct AppState {
    data_dir: PathBuf,
    token: Mutex<String>,
    /// Bridge benar-benar sedang mendengar (ada listener hidup).
    bridge_on: AtomicBool,
    /// Pengguna ingin bridge nyala; watcher menyalakan ulang bila
    /// alamat tailnet muncul/berubah atau bind sempat gagal.
    bridge_wanted: AtomicBool,
    bridge_gen: AtomicU64,
    /// Serialisasi start/stop/restart bridge (UI vs watcher).
    bridge_lock: Mutex<()>,
    bound: Mutex<Vec<String>>,
    bridge_warning: Mutex<Option<String>>,
    activity: Mutex<Vec<Activity>>,
    last_request_at: Mutex<Option<u64>>,
    mcp_ok_at: Mutex<Option<u64>>,
    mcp: Mutex<Option<McpProc>>,
    mcp_initialized: AtomicBool,
    /// Status `tailscale serve` (HTTPS). Diisi watcher/startup;
    /// pengguna tidak perlu menjalankan perintah terminal apa pun.
    serve: Mutex<ServeStatus>,
    serve_lock: Mutex<()>,
}

#[derive(Clone, Default)]
struct ServeStatus {
    /// "belum" | "aktif" | "gagal"
    state: String,
    detail: String,
    https_url: Option<String>,
    last_try: u64,
}

impl AppState {
    fn token_path(&self) -> PathBuf {
        self.data_dir.join("token.txt")
    }
    fn save_token(&self, token: &str) {
        let _ = std::fs::create_dir_all(&self.data_dir);
        let path = self.token_path();
        if std::fs::write(&path, token).is_ok() {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600));
            }
        }
    }
    fn load_or_create_token(&self) -> String {
        if let Ok(t) = std::fs::read_to_string(self.token_path()) {
            let t = t.trim().to_string();
            if t.len() >= 32 {
                return t;
            }
        }
        let t = generate_token();
        self.save_token(&t);
        t
    }
    fn push_activity(&self, a: Activity) {
        let mut list = lock(&self.activity);
        list.push(a);
        if list.len() > 100 {
            let drop = list.len() - 100;
            list.drain(0..drop);
        }
    }
}

// ---------------------------------------------------------------- MCP proc

struct McpProc {
    child: Child,
    stdin: ChildStdin,
    lines: Receiver<String>,
}

fn spawn_mcp() -> Result<McpProc, String> {
    if !Path::new(STUDIO_MCP).exists() {
        return Err(format!(
            "StudioMCP tidak ditemukan di {STUDIO_MCP}. Pasang/update Roblox Studio dulu."
        ));
    }
    let mut child = Command::new(STUDIO_MCP)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|e| format!("StudioMCP gagal dijalankan: {e}"))?;
    let stdin = child.stdin.take().ok_or("stdin StudioMCP tidak ada")?;
    let stdout = child.stdout.take().ok_or("stdout StudioMCP tidak ada")?;
    let (tx, rx) = channel::<String>();
    std::thread::spawn(move || {
        let reader = BufReader::new(stdout);
        for line in reader.lines() {
            match line {
                Ok(l) => {
                    if tx.send(l).is_err() {
                        break;
                    }
                }
                Err(_) => break,
            }
        }
    });
    Ok(McpProc {
        child,
        stdin,
        lines: rx,
    })
}

impl McpProc {
    fn alive(&mut self) -> bool {
        matches!(self.child.try_wait(), Ok(None))
    }
    fn send(&mut self, msg: &Value) -> Result<(), String> {
        let line = serde_json::to_string(msg).map_err(|e| e.to_string())?;
        self.stdin
            .write_all(line.as_bytes())
            .and_then(|_| self.stdin.write_all(b"\n"))
            .and_then(|_| self.stdin.flush())
            .map_err(|e| format!("gagal kirim ke StudioMCP: {e}"))
    }
    /// Baca respons dengan id yang cocok; notifikasi server dilewati.
    fn recv_for(&mut self, want_id: &Value, timeout: Duration) -> Result<Value, String> {
        let deadline = Instant::now() + timeout;
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(
                    "StudioMCP tidak menjawab (timeout). Pastikan Roblox Studio terbuka dan MCP diaktifkan: Assistant > … > Manage MCP Servers > Enable Studio as MCP server."
                        .to_string(),
                );
            }
            match self.lines.recv_timeout(left) {
                Ok(line) => {
                    let v: Value = match serde_json::from_str(line.trim()) {
                        Ok(v) => v,
                        Err(_) => continue,
                    };
                    if v.get("id") == Some(want_id) {
                        return Ok(v);
                    }
                    // Notifikasi / respons lain: lewati.
                }
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                    return Err(
                        "StudioMCP tidak menjawab (timeout). Pastikan Roblox Studio terbuka dan MCP diaktifkan: Assistant > … > Manage MCP Servers > Enable Studio as MCP server."
                            .to_string(),
                    );
                }
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                    return Err(
                        "Proses StudioMCP berhenti. Buka Roblox Studio, aktifkan MCP (Assistant > … > Manage MCP Servers > Enable Studio as MCP server), lalu coba lagi."
                            .to_string(),
                    );
                }
            }
        }
    }
}

fn initialize_params() -> Value {
    json!({
        "protocolVersion": "2025-03-26",
        "capabilities": {},
        "clientInfo": {"name": "gamerz", "version": env!("CARGO_PKG_VERSION")}
    })
}

/// Kirim satu request JSON-RPC ke StudioMCP (spawn/restart bila perlu).
/// Request non-initialize yang datang sebelum initialize akan didahului
/// initialize otomatis supaya client sederhana tetap jalan.
fn mcp_call(state: &AppState, req: &Value, timeout: Duration) -> Result<Value, String> {
    let method = req.get("method").and_then(Value::as_str).unwrap_or("");
    let id = req.get("id").cloned().unwrap_or(Value::Null);
    let is_notification = req.get("id").is_none();
    let mut guard = lock(&state.mcp);
    // (Re)spawn bila belum ada / sudah mati.
    let need_spawn = match guard.as_mut() {
        None => true,
        Some(p) => !p.alive(),
    };
    if need_spawn {
        *guard = Some(spawn_mcp()?);
        state.mcp_initialized.store(false, Ordering::SeqCst);
    }
    let proc = guard.as_mut().unwrap();
    let result = (|| -> Result<Value, String> {
        if method != "initialize"
            && !state.mcp_initialized.load(Ordering::SeqCst)
            && method != "notifications/initialized"
        {
            let init_id = json!("gamerz-init");
            proc.send(&json!({"jsonrpc":"2.0","id":init_id,"method":"initialize","params":initialize_params()}))?;
            let resp = proc.recv_for(&init_id, timeout)?;
            if resp.get("error").is_some() {
                return Ok(jsonrpc_error(
                    id.clone(),
                    -32000,
                    "Studio menolak initialize. Aktifkan MCP di Studio: Assistant > … > Manage MCP Servers > Enable Studio as MCP server.",
                ));
            }
            proc.send(&json!({"jsonrpc":"2.0","method":"notifications/initialized"}))?;
            state.mcp_initialized.store(true, Ordering::SeqCst);
        }
        proc.send(req)?;
        if is_notification {
            if method == "notifications/initialized" {
                state.mcp_initialized.store(true, Ordering::SeqCst);
            }
            return Ok(json!({"ok": true}));
        }
        let resp = proc.recv_for(&id, timeout)?;
        if method == "initialize" && resp.get("error").is_none() {
            // Client akan kirim notifications/initialized sendiri;
            // tandai siap supaya request berikutnya tidak dobel-init.
            state.mcp_initialized.store(true, Ordering::SeqCst);
        }
        Ok(resp)
    })();
    if result.is_err() {
        // Proses dianggap rusak; panggilan berikutnya spawn ulang.
        if let Some(mut p) = guard.take() {
            let _ = p.child.kill();
        }
        state.mcp_initialized.store(false, Ordering::SeqCst);
    }
    result
}

// ---------------------------------------------------------------- detection

fn studio_installed() -> bool {
    Path::new(STUDIO_APP).exists()
        || dirs_home().join("Applications/RobloxStudio.app").exists()
}

fn dirs_home() -> PathBuf {
    std::env::var_os("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("/"))
}

fn studio_running() -> bool {
    Command::new("pgrep")
        .args(["-f", "RobloxStudio"])
        .output()
        .map(|o| o.status.success())
        .unwrap_or(false)
}

fn tailscale_cli() -> Option<PathBuf> {
    let candidates = [
        "/usr/local/bin/tailscale",
        "/opt/homebrew/bin/tailscale",
        "/Applications/Tailscale.app/Contents/MacOS/tailscale",
        "/Applications/Tailscale.app/Contents/MacOS/Tailscale",
    ];
    for c in candidates {
        if Path::new(c).exists() {
            return Some(PathBuf::from(c));
        }
    }
    None
}

fn tailscale_installed() -> bool {
    Path::new("/Applications/Tailscale.app").exists() || tailscale_cli().is_some()
}

#[derive(Default, Clone)]
struct Tailnet {
    ips: Vec<Ipv4Addr>,
    magic_dns: Option<String>,
}

fn tailnet_info() -> Tailnet {
    let mut info = Tailnet::default();
    if let Some(cli) = tailscale_cli() {
        if let Ok(out) = Command::new(&cli).env("TAILSCALE_BE_CLI", "1").args(["status", "--json"]).output() {
            if let Ok(v) = serde_json::from_slice::<Value>(&out.stdout) {
                if let Some(self_node) = v.get("Self") {
                    if let Some(ips) = self_node.get("TailscaleIPs").and_then(Value::as_array) {
                        for ip in ips {
                            if let Some(s) = ip.as_str() {
                                if let Ok(parsed) = s.parse::<Ipv4Addr>() {
                                    if is_tailnet_ip(parsed) {
                                        info.ips.push(parsed);
                                    }
                                }
                            }
                        }
                    }
                    if let Some(dns) = self_node.get("DNSName").and_then(Value::as_str) {
                        let dns = dns.trim_end_matches('.').to_string();
                        if !dns.is_empty() {
                            info.magic_dns = Some(dns);
                        }
                    }
                }
            }
        }
        if info.ips.is_empty() {
            if let Ok(out) = Command::new(&cli).env("TAILSCALE_BE_CLI", "1").args(["ip", "-4"]).output() {
                let text = String::from_utf8_lossy(&out.stdout);
                info.ips = parse_ipv4s(&text)
                    .into_iter()
                    .filter(|ip| is_tailnet_ip(*ip))
                    .collect();
            }
        }
    }
    if info.ips.is_empty() {
        // Cadangan: cari alamat 100.64.0.0/10 di interface lokal.
        if let Ok(out) = Command::new("ifconfig").output() {
            let text = String::from_utf8_lossy(&out.stdout);
            info.ips = parse_ipv4s(&text)
                .into_iter()
                .filter(|ip| is_tailnet_ip(*ip))
                .collect();
        }
    }
    info
}

// ---------------------------------------------------------------- serve HTTPS

/// Jalankan perintah dengan batas waktu; perintah yang menggantung
/// (mis. tailscale menunggu sesuatu) tidak boleh membekukan watcher/UI.
fn run_command_timeout(
    program: &Path,
    args: &[&str],
    timeout: Duration,
) -> Result<(bool, String), String> {
    let mut child = Command::new(program)
        // Binary aplikasi Tailscale macOS memutuskan GUI vs CLI dari
        // environment; dari aplikasi GUI tidak ada SHLVL/TERM/PS1,
        // jadi tanpa ini ia membuka GUI kedua ("failed to start
        // another instance already running") dan tidak menjawab CLI.
        // Itu sebabnya MagicDNS tidak terdeteksi dan serve gagal.
        .env("TAILSCALE_BE_CLI", "1")
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| e.to_string())?;
    let deadline = Instant::now() + timeout;
    loop {
        match child.try_wait() {
            Ok(Some(_)) => {
                let out = child.wait_with_output().map_err(|e| e.to_string())?;
                let text = format!(
                    "{}{}",
                    String::from_utf8_lossy(&out.stdout),
                    String::from_utf8_lossy(&out.stderr)
                );
                return Ok((out.status.success(), text));
            }
            Ok(None) => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err(format!(
                        "perintah {} {} tidak selesai dalam {} detik",
                        program.display(),
                        args.join(" "),
                        timeout.as_secs()
                    ));
                }
                std::thread::sleep(Duration::from_millis(100));
            }
            Err(e) => return Err(e.to_string()),
        }
    }
}

/// Dari JSON `tailscale serve status --json`, cari handler HTTPS yang
/// mem-proxy ke bridge lokal. Return URL https-nya bila aktif.
fn serve_https_url(status: &Value) -> Option<String> {
    let web = status.get("Web")?.as_object()?;
    let want = format!("http://127.0.0.1:{BRIDGE_PORT}");
    for (hostport, cfg) in web {
        if let Some(handlers) = cfg.get("Handlers").and_then(Value::as_object) {
            for handler in handlers.values() {
                if handler.get("Proxy").and_then(Value::as_str) == Some(want.as_str()) {
                    let host = hostport.rsplit_once(':').map(|(h, _)| h).unwrap_or(hostport);
                    return Some(format!("https://{host}"));
                }
            }
        }
    }
    None
}

fn check_serve(cli: &Path) -> Option<String> {
    let (_, text) =
        run_command_timeout(cli, &["serve", "status", "--json"], Duration::from_secs(10)).ok()?;
    let v: Value = serde_json::from_str(text.trim()).ok()?;
    serve_https_url(&v)
}

/// Pastikan `tailscale serve` aktif mem-proxy HTTPS -> bridge lokal.
/// Dipanggil otomatis saat aplikasi dibuka dan oleh watcher; tombol
/// "Aktifkan serve" hanya jalan pintas manual. Tanpa terminal.
fn ensure_serve(state: &Arc<AppState>) -> Result<String, String> {
    let _guard = lock(&state.serve_lock);
    let cli = tailscale_cli().ok_or("Tailscale belum terpasang.")?;
    if let Some(url) = check_serve(&cli) {
        *lock(&state.serve) = ServeStatus {
            state: "aktif".into(),
            detail: format!("HTTPS aktif: {url}"),
            https_url: Some(url.clone()),
            last_try: now_secs(),
        };
        return Ok(format!("Serve sudah aktif. Bridge bisa diakses HTTPS di {url}"));
    }
    {
        let mut st = lock(&state.serve);
        st.last_try = now_secs();
    }
    let target = format!("http://127.0.0.1:{BRIDGE_PORT}");
    let result = run_command_timeout(
        &cli,
        &["serve", "--bg", &target],
        Duration::from_secs(25),
    );
    // Verifikasi dari status serve, bukan dari klaim perintahnya.
    if let Some(url) = check_serve(&cli) {
        *lock(&state.serve) = ServeStatus {
            state: "aktif".into(),
            detail: format!("HTTPS aktif: {url}"),
            https_url: Some(url.clone()),
            last_try: now_secs(),
        };
        return Ok(format!(
            "Serve aktif. Bridge sekarang bisa diakses HTTPS di {url}"
        ));
    }
    let detail = match result {
        Ok((_, text)) => {
            let t = text.trim();
            if t.is_empty() {
                "perintah serve selesai tapi statusnya belum menunjukkan proxy HTTPS".to_string()
            } else {
                t.chars().take(400).collect()
            }
        }
        Err(e) => e,
    };
    let msg = format!(
        "Serve belum aktif: {detail}. Kalau Tailscale minta HTTPS diaktifkan, buka admin console Tailscale > DNS > Enable HTTPS, lalu klik Aktifkan serve lagi."
    );
    *lock(&state.serve) = ServeStatus {
        state: "gagal".into(),
        detail: msg.clone(),
        https_url: None,
        last_try: now_secs(),
    };
    Err(msg)
}

// ---------------------------------------------------------------- bridge HTTP

fn http_respond(stream: &mut TcpStream, code: u16, body: &str) {
    let reason = match code {
        200 => "OK",
        202 => "Accepted",
        400 => "Bad Request",
        401 => "Unauthorized",
        404 => "Not Found",
        405 => "Method Not Allowed",
        _ => "Error",
    };
    let allow = if code == 405 {
        "Allow: POST\r\n"
    } else {
        ""
    };
    let resp = format!(
        "HTTP/1.1 {code} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n{allow}Connection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(resp.as_bytes());
    let _ = stream.flush();
    let _ = stream.shutdown(std::net::Shutdown::Write);
}

/// Akhir header HTTP: terima CRLF maupun LF polos (client sederhana
/// kadang hanya kirim \n\n; menunggu \r\n\r\n bikin koneksi terasa
/// kosong/menggantung). Return (posisi mulai terminator, panjangnya).
fn find_header_end(buf: &[u8]) -> Option<(usize, usize)> {
    let crlf = find_subslice(buf, b"\r\n\r\n").map(|p| (p, 4));
    let lf = find_subslice(buf, b"\n\n").map(|p| (p, 2));
    match (crlf, lf) {
        (Some(a), Some(b)) => Some(if a.0 <= b.0 { a } else { b }),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    }
}

/// Ukuran chunk dari baris chunked transfer-encoding (boleh ada
/// ekstensi ";..."). None bila tidak valid.
fn parse_chunk_size(line: &str) -> Option<usize> {
    let hex = line.trim().split(';').next()?.trim();
    usize::from_str_radix(hex, 16).ok()
}

/// Baca body chunked dari reader (sudah termasuk sisa buffer awal).
/// Return None bila format rusak / melebihi batas.
fn read_chunked_body(reader: &mut impl Read, limit: usize) -> Option<Vec<u8>> {
    let mut body: Vec<u8> = Vec::new();
    let mut byte = [0u8; 1];
    loop {
        // Satu baris ukuran chunk.
        let mut line: Vec<u8> = Vec::new();
        loop {
            match reader.read(&mut byte) {
                Ok(0) => return None,
                Ok(_) => {
                    if byte[0] == b'\n' {
                        break;
                    }
                    line.push(byte[0]);
                    if line.len() > 128 {
                        return None;
                    }
                }
                Err(_) => return None,
            }
        }
        let size = parse_chunk_size(&String::from_utf8_lossy(&line))?;
        if size == 0 {
            // Trailer sampai baris kosong; abaikan isinya (terbatas).
            let mut trailer_bytes = 0usize;
            let mut prev_empty = true;
            loop {
                match reader.read(&mut byte) {
                    Ok(0) => break,
                    Ok(_) => {
                        trailer_bytes += 1;
                        if trailer_bytes > 16 * 1024 {
                            return None;
                        }
                        if byte[0] == b'\n' {
                            if prev_empty {
                                break;
                            }
                            prev_empty = true;
                        } else if byte[0] != b'\r' {
                            prev_empty = false;
                        }
                    }
                    Err(_) => break,
                }
            }
            return Some(body);
        }
        if body.len() + size > limit {
            return None;
        }
        let mut chunk = vec![0u8; size];
        reader.read_exact(&mut chunk).ok()?;
        body.extend_from_slice(&chunk);
        // CRLF (atau LF) sesudah chunk.
        let mut crlf = [0u8; 2];
        match reader.read(&mut crlf[..1]) {
            Ok(1) if crlf[0] == b'\r' => {
                let _ = reader.read(&mut crlf[1..]);
            }
            Ok(1) if crlf[0] == b'\n' => {}
            _ => return None,
        }
    }
}

fn handle_conn(state: Arc<AppState>, mut stream: TcpStream, source: &'static str) {
    let started = Instant::now();
    // PENTING: listener dibuat non-blocking untuk accept loop, dan di
    // macOS socket hasil accept bisa ikut non-blocking. Kalau dibiarkan,
    // read pertama yang datanya belum sampai (request dari Tailscale
    // butuh waktu) langsung WouldBlock dan koneksi ditutup kosong —
    // persis gejala "bridge tidak menjawab / kosong" dari Muse.
    // Paksa blocking lagi di sini dan di accept loop.
    let _ = stream.set_nonblocking(false);
    let _ = stream.set_nodelay(true);
    let _ = stream.set_read_timeout(Some(Duration::from_secs(30)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(30)));
    // Baca header.
    let mut buf: Vec<u8> = Vec::new();
    let mut chunk = [0u8; 8192];
    let header_end;
    loop {
        match stream.read(&mut chunk) {
            Ok(0) => {
                // Probe kosong: tutup diam-diam. Data sebagian tapi
                // header tidak lengkap: balas 400, jangan kosong.
                if !buf.is_empty() {
                    http_respond(&mut stream, 400, "{\"error\":\"header tidak lengkap\"}");
                }
                return;
            }
            Ok(n) => {
                buf.extend_from_slice(&chunk[..n]);
                if let Some((pos, len)) = find_header_end(&buf) {
                    header_end = pos + len;
                    break;
                }
                if buf.len() > 64 * 1024 {
                    http_respond(&mut stream, 400, "{\"error\":\"header terlalu besar\"}");
                    return;
                }
            }
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                // Jangan tutup koneksi hanya karena data belum sampai.
                if started.elapsed() > Duration::from_secs(30) {
                    return;
                }
                std::thread::sleep(Duration::from_millis(20));
            }
            Err(_) => {
                if !buf.is_empty() {
                    http_respond(&mut stream, 400, "{\"error\":\"header tidak lengkap\"}");
                }
                return;
            }
        }
    }
    let head = String::from_utf8_lossy(&buf[..header_end]).to_string();
    let mut lines = head.lines();
    let request_line = lines.next().unwrap_or("");
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("").to_string();
    let path = parts.next().unwrap_or("/").to_string();
    let headers: Vec<(String, String)> = lines
        .filter_map(|l| {
            let (k, v) = l.split_once(':')?;
            Some((k.trim().to_string(), v.trim().to_string()))
        })
        .collect();
    // Client yang kirim "Expect: 100-continue" menunggu balasan ini
    // sebelum mengirim body; tanpa ini request menggantung.
    if headers.iter().any(|(k, v)| {
        k.eq_ignore_ascii_case("expect") && v.eq_ignore_ascii_case("100-continue")
    }) {
        let _ = stream.write_all(b"HTTP/1.1 100 Continue\r\n\r\n");
        let _ = stream.flush();
    }
    let chunked = headers.iter().any(|(k, v)| {
        k.eq_ignore_ascii_case("transfer-encoding")
            && v.to_ascii_lowercase().contains("chunked")
    });
    let content_length: usize = headers
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case("content-length"))
        .and_then(|(_, v)| v.parse().ok())
        .unwrap_or(0);
    if content_length > 8 * 1024 * 1024 {
        http_respond(&mut stream, 400, "{\"error\":\"body terlalu besar\"}");
        return;
    }
    let initial: Vec<u8> = buf[header_end..].to_vec();
    let body: Vec<u8> = if chunked {
        let mut reader = std::io::Cursor::new(initial).chain(&mut stream);
        match read_chunked_body(&mut reader, 8 * 1024 * 1024) {
            Some(b) => b,
            None => {
                http_respond(&mut stream, 400, "{\"error\":\"body chunked tidak valid\"}");
                return;
            }
        }
    } else {
        let mut body = initial;
        while body.len() < content_length {
            match stream.read(&mut chunk) {
                Ok(0) => break,
                Ok(n) => body.extend_from_slice(&chunk[..n]),
                Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    if started.elapsed() > Duration::from_secs(60) {
                        break;
                    }
                    std::thread::sleep(Duration::from_millis(20));
                }
                Err(_) => break,
            }
        }
        body.truncate(content_length);
        body
    };
    let route = path.split('?').next().unwrap_or("/");

    if (route == "/health" || route == "/") && (method == "GET" || method == "HEAD") {
        let body = json!({
            "ok": true,
            "app": "gamerz",
            "version": env!("CARGO_PKG_VERSION"),
            "bridge": state.bridge_on.load(Ordering::SeqCst),
            "bound": lock(&state.bound).clone(),
            "studio_mcp_present": Path::new(STUDIO_MCP).exists(),
            "studio_running": studio_running(),
            "mcp_endpoint": "/mcp",
        })
        .to_string();
        http_respond(&mut stream, 200, &body);
        return;
    }
    if route != "/mcp" {
        http_respond(&mut stream, 404, "{\"error\":\"tidak ada\"}");
        return;
    }
    if method != "POST" {
        http_respond(&mut stream, 405, "{\"error\":\"pakai POST\"}");
        return;
    }
    // Token wajib. Token tidak pernah dicatat.
    let expected = lock(&state.token).clone();
    let given = token_from_headers(&headers).unwrap_or_default();
    if !token_matches(&given, &expected) {
        state.push_activity(Activity {
            at: now_secs(),
            label: "request tanpa token valid".to_string(),
            status: "ditolak".to_string(),
            duration_ms: started.elapsed().as_millis() as u64,
            source: source.to_string(),
        });
        let body = jsonrpc_error(Value::Null, -32001, "token salah / tidak ada").to_string();
        http_respond(&mut stream, 401, &body);
        return;
    }
    *lock(&state.last_request_at) = Some(now_secs());
    let parsed: Result<Value, _> = serde_json::from_slice(&body);
    let req = match parsed {
        Ok(v) => v,
        Err(_) => {
            let body = jsonrpc_error(Value::Null, -32700, "JSON tidak valid").to_string();
            http_respond(&mut stream, 400, &body);
            return;
        }
    };
    // Batch atau tunggal.
    let requests: Vec<Value> = if let Some(arr) = req.as_array() {
        arr.clone()
    } else {
        vec![req]
    };
    let mut responses: Vec<Value> = Vec::new();
    for r in &requests {
        let label = activity_label(r);
        let t0 = Instant::now();
        let (resp, status) = match mcp_call(&state, r, MCP_TIMEOUT) {
            Ok(v) => {
                let st = if v.get("error").is_some() {
                    "error"
                } else {
                    "ok"
                };
                if st == "ok" {
                    *lock(&state.mcp_ok_at) = Some(now_secs());
                }
                (v, st)
            }
            Err(e) => (
                jsonrpc_error(r.get("id").cloned().unwrap_or(Value::Null), -32000, &e),
                "error",
            ),
        };
        state.push_activity(Activity {
            at: now_secs(),
            label,
            status: status.to_string(),
            duration_ms: t0.elapsed().as_millis() as u64,
            source: source.to_string(),
        });
        if r.get("id").is_some() {
            responses.push(resp);
        }
    }
    if responses.is_empty() {
        http_respond(&mut stream, 202, "{\"ok\":true}");
    } else if responses.len() == 1 {
        http_respond(&mut stream, 200, &responses[0].to_string());
    } else {
        http_respond(&mut stream, 200, &Value::Array(responses).to_string());
    }
}

fn find_subslice(hay: &[u8], needle: &[u8]) -> Option<usize> {
    hay.windows(needle.len()).position(|w| w == needle)
}

/// Alamat yang harus didengarkan bridge: localhost + IP tailnet
/// saja, tidak pernah 0.0.0.0 (tidak dibuka ke LAN/internet umum).
fn bridge_addrs(tailnet_ips: &[Ipv4Addr]) -> Vec<(IpAddr, &'static str)> {
    let mut addrs = vec![(IpAddr::V4(Ipv4Addr::LOCALHOST), "lokal")];
    for ip in tailnet_ips {
        if is_tailnet_ip(*ip) && !addrs.iter().any(|(a, _)| *a == IpAddr::V4(*ip)) {
            addrs.push((IpAddr::V4(*ip), "tailnet"));
        }
    }
    addrs
}

fn desired_bound() -> Vec<String> {
    bridge_addrs(&tailnet_info().ips)
        .iter()
        .map(|(ip, _)| format!("{ip}:{BRIDGE_PORT}"))
        .collect()
}

/// Bind satu alamat, ulangi sebentar bila port masih dilepas
/// listener lama (restart/toggle cepat).
fn bind_with_retry(ip: IpAddr) -> Result<TcpListener, std::io::Error> {
    let mut last: Option<std::io::Error> = None;
    for attempt in 0..10 {
        match TcpListener::bind((ip, BRIDGE_PORT)) {
            Ok(listener) => return Ok(listener),
            Err(e) => {
                let in_use = e.kind() == std::io::ErrorKind::AddrInUse;
                last = Some(e);
                if !in_use || attempt == 9 {
                    break;
                }
                std::thread::sleep(Duration::from_millis(150));
            }
        }
    }
    Err(last.unwrap())
}

/// Nyalakan bridge. Pemanggil harus memegang bridge_lock.
fn start_bridge_locked(state: &Arc<AppState>) -> Result<Vec<String>, String> {
    state.bridge_wanted.store(true, Ordering::SeqCst);
    let gen = state.bridge_gen.fetch_add(1, Ordering::SeqCst) + 1;
    let addrs = bridge_addrs(&tailnet_info().ips);
    // PENTING: bridge_on dinyalakan SEBELUM thread accept dibuat.
    // Versi lama menyalakannya sesudah spawn, jadi thread accept
    // bisa melihat bridge_on=false lalu langsung berhenti dan
    // menutup listener-nya, padahal UI mengaku "dengar di
    // 100.x:8765". Dari Tailscale hasilnya koneksi kosong/putus.
    // Thread accept sekarang hanya berhenti bila generasinya
    // diganti (stop/restart), bukan membaca bridge_on.
    state.bridge_on.store(true, Ordering::SeqCst);
    let mut bound = Vec::new();
    let mut failures: Vec<String> = Vec::new();
    for (ip, source) in addrs {
        match bind_with_retry(ip) {
            Ok(listener) => {
                let _ = listener.set_nonblocking(true);
                bound.push(format!("{ip}:{BRIDGE_PORT}"));
                let st = state.clone();
                std::thread::spawn(move || loop {
                    if st.bridge_gen.load(Ordering::SeqCst) != gen {
                        break;
                    }
                    match listener.accept() {
                        Ok((stream, _)) => {
                            // Socket accept bisa mewarisi non-blocking
                            // dari listener di macOS; paksa blocking
                            // supaya request Tailscale tidak ditutup
                            // kosong sebelum datanya sampai.
                            let _ = stream.set_nonblocking(false);
                            let _ = stream.set_nodelay(true);
                            let st2 = st.clone();
                            std::thread::spawn(move || handle_conn(st2, stream, source));
                        }
                        Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                            std::thread::sleep(Duration::from_millis(80));
                        }
                        Err(_) => std::thread::sleep(Duration::from_millis(300)),
                    }
                });
            }
            Err(e) => failures.push(format!("{ip}:{BRIDGE_PORT} gagal: {e}")),
        }
    }
    if bound.is_empty() {
        state.bridge_on.store(false, Ordering::SeqCst);
        *lock(&state.bound) = Vec::new();
        let msg = format!(
            "Bridge gagal jalan. Port {BRIDGE_PORT} mungkin dipakai Gamerz versi lama yang masih terbuka — tutup dulu versi lamanya. {}",
            failures.join("; ")
        );
        *lock(&state.bridge_warning) = Some(msg.clone());
        return Err(msg);
    }
    *lock(&state.bound) = bound.clone();
    *lock(&state.bridge_warning) = if failures.is_empty() {
        None
    } else {
        Some(format!(
            "Sebagian alamat gagal didengarkan: {}. Akses lewat alamat itu belum bisa; watcher akan coba lagi.",
            failures.join("; ")
        ))
    };
    Ok(bound)
}

fn start_bridge(state: &Arc<AppState>) -> Result<Vec<String>, String> {
    let _guard = lock(&state.bridge_lock);
    start_bridge_locked(state)
}

/// Matikan listener generasi sekarang. Pemanggil memegang bridge_lock.
fn stop_listeners_locked(state: &AppState) {
    state.bridge_gen.fetch_add(1, Ordering::SeqCst);
    state.bridge_on.store(false, Ordering::SeqCst);
    lock(&state.bound).clear();
}

fn stop_bridge(state: &AppState) {
    let _guard = lock(&state.bridge_lock);
    state.bridge_wanted.store(false, Ordering::SeqCst);
    stop_listeners_locked(state);
    *lock(&state.bridge_warning) = None;
}

/// Watcher: bridge harus tetap bisa diakses lewat Tailscale walau
/// Gamerz dibuka sebelum Tailscale nyambung, IP tailnet berubah,
/// atau bind awal sempat gagal (mis. versi lama masih terbuka).
/// Jalan terus selama aplikasi hidup; hanya bertindak bila
/// pengguna ingin bridge nyala.
/// Apakah bridge perlu di-restart? Aturan anti-flapping:
/// - belum ada listener -> restart;
/// - alamat tailnet yang terdeteksi belum ikut didengarkan -> restart;
/// - deteksi tailnet sesaat kosong TIDAK boleh membuang listener
///   tailnet yang sudah jalan (itu bikin bridge putus-nyambung);
/// - self-probe /health gagal 2x berturut-turut -> restart.
fn bridge_restart_needed(current: &[String], desired: &[String], probe_failures: u32) -> bool {
    if current.is_empty() {
        return true;
    }
    if probe_failures >= 2 {
        return true;
    }
    desired
        .iter()
        .filter(|a| !a.starts_with("127.0.0.1:"))
        .any(|a| !current.contains(a))
}

/// Probe diri sendiri: GET /health ke tiap alamat yang didengarkan.
/// Membuktikan listener benar-benar menjawab, bukan sekadar ter-bind.
/// Probe tidak dicatat sebagai aktivitas/request Muse.
fn probe_bridge(bound: &[String]) -> bool {
    if bound.is_empty() {
        return false;
    }
    for addr in bound {
        let sock: std::net::SocketAddr = match addr.parse() {
            Ok(a) => a,
            Err(_) => return false,
        };
        let mut stream = match TcpStream::connect_timeout(&sock, Duration::from_secs(3)) {
            Ok(s) => s,
            Err(_) => return false,
        };
        let _ = stream.set_nonblocking(false);
        let _ = stream.set_read_timeout(Some(Duration::from_secs(3)));
        let _ = stream.set_write_timeout(Some(Duration::from_secs(3)));
        if stream
            .write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .is_err()
        {
            return false;
        }
        let mut resp = String::new();
        if stream.read_to_string(&mut resp).is_err() {
            return false;
        }
        if !resp.contains("200") || !resp.contains("\"ok\":true") {
            return false;
        }
    }
    true
}

fn spawn_bridge_watcher(state: Arc<AppState>) {
    std::thread::spawn(move || {
        let mut probe_failures: u32 = 0;
        let mut last_serve_try: u64 = 0;
        loop {
            std::thread::sleep(Duration::from_secs(5));
            if !state.bridge_wanted.load(Ordering::SeqCst) {
                continue;
            }
            // HTTPS serve: coba otomatis, ulangi tiap ~30 detik
            // sampai aktif. Pengguna tidak menjalankan terminal.
            let serve_ok = lock(&state.serve).state == "aktif";
            if !serve_ok && now_secs().saturating_sub(last_serve_try) >= 30 {
                last_serve_try = now_secs();
                let st = state.clone();
                std::thread::spawn(move || {
                    let _ = ensure_serve(&st);
                });
            }
            let desired = desired_bound();
            let current = lock(&state.bound).clone();
            if state.bridge_on.load(Ordering::SeqCst) && !current.is_empty() {
                if probe_bridge(&current) {
                    probe_failures = 0;
                } else {
                    probe_failures += 1;
                }
            }
            if !bridge_restart_needed(&current, &desired, probe_failures)
                && state.bridge_on.load(Ordering::SeqCst)
            {
                continue;
            }
            let _guard = lock(&state.bridge_lock);
            if !state.bridge_wanted.load(Ordering::SeqCst) {
                continue;
            }
            let current = lock(&state.bound).clone();
            if state.bridge_on.load(Ordering::SeqCst)
                && !bridge_restart_needed(&current, &desired, probe_failures)
            {
                continue;
            }
            stop_listeners_locked(&state);
            std::thread::sleep(Duration::from_millis(350));
            if start_bridge_locked(&state).is_ok() {
                probe_failures = 0;
            }
        }
    });
}

// ---------------------------------------------------------------- UI state

#[derive(Serialize)]
struct Check {
    id: String,
    title: String,
    status: String, // "ok" | "warn" | "bad"
    detail: String,
    action: Option<String>,
    action_label: Option<String>,
}

#[derive(Serialize)]
struct UiState {
    ready: bool,
    ready_reason: String,
    checks: Vec<Check>,
    bridge_on: bool,
    bound: Vec<String>,
    bridge_warning: Option<String>,
    port: u16,
    token: String,
    magic_dns: Option<String>,
    tailnet_ips: Vec<String>,
    serve_command: String,
    serve_state: String,
    serve_detail: String,
    https_url: Option<String>,
    activity: Vec<Activity>,
    last_request_at: Option<u64>,
}

fn build_ui_state(state: &AppState) -> UiState {
    let studio = studio_installed();
    let mcp_present = Path::new(STUDIO_MCP).exists();
    let running = studio_running();
    let mcp_ok = lock(&state.mcp_ok_at).is_some();
    let ts_installed = tailscale_installed();
    let tailnet = tailnet_info();
    let ts_connected = !tailnet.ips.is_empty();
    let bridge_on = state.bridge_on.load(Ordering::SeqCst);
    let bridge_warning = lock(&state.bridge_warning).clone();
    let bound_now = lock(&state.bound).clone();
    // Bridge dianggap siap dari Tailscale hanya bila alamat tailnet
    // benar-benar ikut didengarkan, bukan sekadar terdeteksi.
    let tailnet_bound = tailnet
        .ips
        .iter()
        .any(|ip| bound_now.contains(&format!("{ip}:{BRIDGE_PORT}")));
    let last_request = *lock(&state.last_request_at);
    let serve = lock(&state.serve).clone();
    let serve_ok = serve.state == "aktif" && serve.https_url.is_some();

    let checks = vec![
        Check {
            id: "studio".into(),
            title: "Roblox Studio terpasang".into(),
            status: if studio { "ok" } else { "bad" }.into(),
            detail: if studio {
                STUDIO_APP.to_string()
            } else {
                "Belum ketemu di /Applications. Pasang Roblox Studio dulu ya.".into()
            },
            action: if studio {
                Some("open_studio".into())
            } else {
                Some("open_url:https://create.roblox.com/docs/studio/setup".into())
            },
            action_label: Some(if studio { "Buka Studio" } else { "Cara pasang" }.into()),
        },
        Check {
            id: "studiomcp".into(),
            title: "StudioMCP ada".into(),
            status: if mcp_present { "ok" } else { "bad" }.into(),
            detail: if mcp_present {
                "Binary MCP bawaan Studio ketemu.".into()
            } else {
                "Belum ada. Update Roblox Studio ke versi terbaru.".into()
            },
            action: Some("test_mcp".into()),
            action_label: Some("Tes StudioMCP".into()),
        },
        Check {
            id: "mcp_active".into(),
            title: "Studio jalan + MCP aktif".into(),
            status: if mcp_ok {
                "ok"
            } else if running {
                "warn"
            } else {
                "bad"
            }
            .into(),
            detail: if mcp_ok {
                "StudioMCP sudah pernah menjawab. Beres.".into()
            } else if running {
                "Studio lagi jalan. Aktifkan MCP: Assistant > … > Manage MCP Servers > Enable Studio as MCP server, lalu klik Tes StudioMCP.".into()
            } else {
                "Studio belum jalan. Buka Studio, lalu Assistant > … > Manage MCP Servers > Enable Studio as MCP server.".into()
            },
            action: Some(if running { "test_mcp" } else { "open_studio" }.into()),
            action_label: Some(if running { "Tes StudioMCP" } else { "Buka Studio" }.into()),
        },
        Check {
            id: "tailscale".into(),
            title: "Tailscale terpasang".into(),
            status: if ts_installed { "ok" } else { "bad" }.into(),
            detail: if ts_installed {
                "Aplikasi Tailscale ketemu.".into()
            } else {
                "Belum ada. Pasang dari tailscale.com/download/mac, gratis.".into()
            },
            action: Some(if ts_installed {
                "open_tailscale".into()
            } else {
                "open_url:https://tailscale.com/download/mac".into()
            }),
            action_label: Some(if ts_installed { "Buka Tailscale" } else { "Unduh Tailscale" }.into()),
        },
        Check {
            id: "tailnet".into(),
            title: "Tailscale terhubung".into(),
            status: if ts_connected { "ok" } else { "warn" }.into(),
            detail: if ts_connected {
                match &tailnet.magic_dns {
                    Some(dns) => format!("Nyambung. Alamat Mac ini: {dns}"),
                    None => format!(
                        "Nyambung. IP tailnet: {}",
                        tailnet
                            .ips
                            .iter()
                            .map(|i| i.to_string())
                            .collect::<Vec<_>>()
                            .join(", ")
                    ),
                }
            } else {
                "Belum terhubung. Buka Tailscale, login pakai akunmu sendiri, nyalakan sampai status Connected.".into()
            },
            action: Some("open_tailscale".into()),
            action_label: Some("Buka Tailscale".into()),
        },
        Check {
            id: "bridge".into(),
            title: "Bridge Gamerz jalan".into(),
            status: if bridge_on && (tailnet_bound || !ts_connected) && bridge_warning.is_none() {
                "ok"
            } else if bridge_on {
                "warn"
            } else {
                "bad"
            }
            .into(),
            detail: if bridge_on {
                match &bridge_warning {
                    Some(w) => format!("Dengar di {}. {w}", bound_now.join(", ")),
                    None if ts_connected && !tailnet_bound => format!(
                        "Dengar di {}, tapi alamat Tailscale belum ikut didengarkan. Watcher lagi coba lagi; pastikan Gamerz versi lama sudah ditutup.",
                        bound_now.join(", ")
                    ),
                    None => format!("Dengar di {}", bound_now.join(", ")),
                }
            } else {
                match &bridge_warning {
                    Some(w) => w.clone(),
                    None => "Bridge lagi mati. Nyalakan saklar di bawah.".into(),
                }
            },
            action: Some("toggle_bridge".into()),
            action_label: Some(if bridge_on { "Matikan" } else { "Nyalakan" }.into()),
        },
        Check {
            id: "serve".into(),
            title: "HTTPS aktif (tailscale serve)".into(),
            status: if serve_ok {
                "ok"
            } else if serve.state == "gagal" {
                "warn"
            } else {
                "warn"
            }
            .into(),
            detail: if serve_ok {
                serve.detail.clone()
            } else if serve.state == "gagal" {
                serve.detail.clone()
            } else {
                "Lagi diaktifkan otomatis oleh Gamerz, tanpa terminal. Tunggu sebentar.".into()
            },
            action: Some("enable_serve".into()),
            action_label: Some("Aktifkan serve".into()),
        },
        Check {
            id: "muse".into(),
            title: "Muse terhubung".into(),
            status: if last_request.is_some() { "ok" } else { "warn" }.into(),
            detail: match last_request {
                Some(_) => "Sudah ada request masuk dari Muse. Lihat aktivitas di bawah.".into(),
                None => "Belum ada request masuk. Ini langkah terakhir, setelah alamat + token dikasih ke Zoe lewat halaman aman.".into(),
            },
            action: None,
            action_label: None,
        },
    ];

    let blockers: Vec<&str> = checks
        .iter()
        .filter(|c| c.status == "bad")
        .map(|c| c.title.as_str())
        .collect();
    let ready = blockers.is_empty() && ts_connected && mcp_ok && tailnet_bound && serve_ok;
    let ready_reason = if ready {
        "Semua beres. Muse bisa bangun di Studio lewat jembatan ini.".to_string()
    } else if !blockers.is_empty() {
        format!("Masih kurang: {}.", blockers.join(", "))
    } else if !mcp_ok {
        "Tinggal buktiin StudioMCP: buka Studio, aktifkan MCP, klik Tes StudioMCP.".to_string()
    } else if ts_connected && !tailnet_bound {
        "Bridge belum dengar di alamat Tailscale. Tutup Gamerz versi lama kalau masih terbuka; watcher akan coba lagi sendiri.".to_string()
    } else if !serve_ok {
        "Tinggal HTTPS-nya: Gamerz lagi mengaktifkan tailscale serve otomatis. Kalau tetap gagal, klik Aktifkan serve dan baca pesannya.".to_string()
    } else {
        "Tinggal hubungkan Tailscale biar Muse bisa masuk.".to_string()
    };

    let mut activity = lock(&state.activity).clone();
    activity.reverse();
    UiState {
        ready,
        ready_reason,
        checks,
        bridge_on,
        bound: bound_now,
        bridge_warning,
        port: BRIDGE_PORT,
        token: lock(&state.token).clone(),
        magic_dns: tailnet.magic_dns.clone(),
        tailnet_ips: tailnet.ips.iter().map(|i| i.to_string()).collect(),
        serve_command: format!("tailscale serve --bg http://127.0.0.1:{BRIDGE_PORT}"),
        serve_state: serve.state.clone(),
        serve_detail: serve.detail.clone(),
        https_url: serve.https_url.clone(),
        activity,
        last_request_at: last_request,
    }
}

// ---------------------------------------------------------------- commands

#[tauri::command]
async fn get_state(state: tauri::State<'_, Arc<AppState>>) -> Result<UiState, String> {
    let st = state.inner().clone();
    tauri::async_runtime::spawn_blocking(move || build_ui_state(&st))
        .await
        .map_err(|e| e.to_string())
}

#[tauri::command]
async fn set_bridge(
    state: tauri::State<'_, Arc<AppState>>,
    on: bool,
) -> Result<UiState, String> {
    let st = state.inner().clone();
    tauri::async_runtime::spawn_blocking(move || {
        if on {
            if !st.bridge_on.load(Ordering::SeqCst) {
                start_bridge(&st)?;
            }
        } else {
            stop_bridge(&st);
        }
        Ok(build_ui_state(&st))
    })
    .await
    .map_err(|e| e.to_string())?
}

#[tauri::command]
fn regenerate_token(state: tauri::State<'_, Arc<AppState>>) -> String {
    let token = generate_token();
    state.save_token(&token);
    *lock(&state.token) = token.clone();
    token
}

#[derive(Serialize)]
struct TestResult {
    ok: bool,
    message: String,
    tools: Vec<String>,
}

#[tauri::command]
async fn test_studio_mcp(state: tauri::State<'_, Arc<AppState>>) -> Result<TestResult, String> {
    let st = state.inner().clone();
    tauri::async_runtime::spawn_blocking(move || {
        // Proses segar biar tesnya jujur.
        {
            let mut guard = lock(&st.mcp);
            if let Some(mut p) = guard.take() {
                let _ = p.child.kill();
            }
            st.mcp_initialized.store(false, Ordering::SeqCst);
        }
        let init = json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":initialize_params()});
        match mcp_call(&st, &init, TEST_TIMEOUT) {
            Err(e) => TestResult {
                ok: false,
                message: e,
                tools: vec![],
            },
            Ok(resp) => {
                if let Some(err) = resp.get("error") {
                    return TestResult {
                        ok: false,
                        message: format!(
                            "Studio menolak initialize: {}. Aktifkan MCP: Assistant > … > Manage MCP Servers > Enable Studio as MCP server.",
                            err.get("message").and_then(Value::as_str).unwrap_or("error")
                        ),
                        tools: vec![],
                    };
                }
                let _ = mcp_call(
                    &st,
                    &json!({"jsonrpc":"2.0","method":"notifications/initialized"}),
                    TEST_TIMEOUT,
                );
                let list = json!({"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}});
                match mcp_call(&st, &list, TEST_TIMEOUT) {
                    Err(e) => TestResult {
                        ok: false,
                        message: e,
                        tools: vec![],
                    },
                    Ok(resp) => {
                        let tools: Vec<String> = resp
                            .get("result")
                            .and_then(|r| r.get("tools"))
                            .and_then(Value::as_array)
                            .map(|arr| {
                                arr.iter()
                                    .filter_map(|t| {
                                        t.get("name").and_then(Value::as_str).map(String::from)
                                    })
                                    .collect()
                            })
                            .unwrap_or_default();
                        if tools.is_empty() {
                            TestResult {
                                ok: false,
                                message: format!(
                                    "StudioMCP jawab, tapi daftar tool kosong. Respons: {}",
                                    resp.to_string().chars().take(300).collect::<String>()
                                ),
                                tools,
                            }
                        } else {
                            *lock(&st.mcp_ok_at) = Some(now_secs());
                            TestResult {
                                ok: true,
                                message: format!(
                                    "Beres! StudioMCP jalan, ada {} tool.",
                                    tools.len()
                                ),
                                tools,
                            }
                        }
                    }
                }
            }
        }
    })
    .await
    .map_err(|e| e.to_string())
}

#[tauri::command]
fn do_action(action: String) -> Result<String, String> {
    if action == "open_studio" {
        Command::new("open")
            .arg(STUDIO_APP)
            .spawn()
            .map_err(|e| e.to_string())?;
        return Ok("Roblox Studio dibuka.".into());
    }
    if action == "open_tailscale" {
        Command::new("open")
            .arg("/Applications/Tailscale.app")
            .spawn()
            .map_err(|e| e.to_string())?;
        return Ok("Tailscale dibuka.".into());
    }
    if let Some(url) = action.strip_prefix("open_url:") {
        // Hanya URL https dari daftar tetap di checklist.
        if !url.starts_with("https://") {
            return Err("URL tidak diizinkan.".into());
        }
        Command::new("open")
            .arg(url)
            .spawn()
            .map_err(|e| e.to_string())?;
        return Ok("Dibuka di browser.".into());
    }
    Err(format!("Aksi tidak dikenal: {action}"))
}

/// Aktifkan `tailscale serve` supaya bridge bisa diakses HTTPS di
/// alamat MagicDNS. Otomatis juga dijalankan startup/watcher; tombol
/// ini hanya percobaan manual. Token tetap wajib.
#[tauri::command]
async fn enable_serve(state: tauri::State<'_, Arc<AppState>>) -> Result<String, String> {
    let st = state.inner().clone();
    tauri::async_runtime::spawn_blocking(move || ensure_serve(&st))
        .await
        .map_err(|e| e.to_string())?
}

// ---------------------------------------------------------------- run

pub fn run() {
    tauri::Builder::default()
        .setup(|app| {
            let data_dir = app
                .path()
                .app_data_dir()
                .unwrap_or_else(|_| dirs_home().join("Library/Application Support/app.gamerz.desktop"));
            let state = Arc::new(AppState {
                data_dir,
                token: Mutex::new(String::new()),
                bridge_on: AtomicBool::new(false),
                bridge_wanted: AtomicBool::new(false),
                bridge_gen: AtomicU64::new(0),
                bridge_lock: Mutex::new(()),
                bound: Mutex::new(Vec::new()),
                bridge_warning: Mutex::new(None),
                activity: Mutex::new(Vec::new()),
                last_request_at: Mutex::new(None),
                mcp_ok_at: Mutex::new(None),
                mcp: Mutex::new(None),
                mcp_initialized: AtomicBool::new(false),
                serve: Mutex::new(ServeStatus::default()),
                serve_lock: Mutex::new(()),
            });
            let token = state.load_or_create_token();
            *lock(&state.token) = token;
            // Bridge langsung nyala; saklar di UI bisa matikan.
            // Watcher menjaga alamat tailnet tetap ikut didengarkan
            // walau Tailscale baru nyambung sesudah Gamerz dibuka.
            let _ = start_bridge(&state);
            spawn_bridge_watcher(state.clone());
            // HTTPS langsung diaktifkan sendiri, tanpa terminal.
            let serve_state = state.clone();
            std::thread::spawn(move || {
                let _ = ensure_serve(&serve_state);
            });
            app.manage(state);
            Ok(())
        })
        .invoke_handler(tauri::generate_handler![
            get_state,
            set_bridge,
            regenerate_token,
            test_studio_mcp,
            do_action,
            enable_serve
        ])
        .run(tauri::generate_context!())
        .expect("Gamerz gagal jalan");
}

// ---------------------------------------------------------------- tests

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tailnet_range() {
        assert!(is_tailnet_ip(Ipv4Addr::new(100, 64, 0, 1)));
        assert!(is_tailnet_ip(Ipv4Addr::new(100, 127, 255, 254)));
        assert!(!is_tailnet_ip(Ipv4Addr::new(100, 128, 0, 1)));
        assert!(!is_tailnet_ip(Ipv4Addr::new(100, 63, 0, 1)));
        assert!(!is_tailnet_ip(Ipv4Addr::new(192, 168, 1, 1)));
    }

    #[test]
    fn token_compare() {
        assert!(token_matches("abc123", "abc123"));
        assert!(!token_matches("abc124", "abc123"));
        assert!(!token_matches("abc", "abc123"));
        assert!(!token_matches("", ""));
    }

    #[test]
    fn token_headers() {
        let h = vec![("Authorization".into(), "Bearer rahasia".into())];
        assert_eq!(token_from_headers(&h).as_deref(), Some("rahasia"));
        let h = vec![("x-api-key".into(), "kunci".into())];
        assert_eq!(token_from_headers(&h).as_deref(), Some("kunci"));
        assert_eq!(token_from_headers(&[]), None);
    }

    #[test]
    fn generated_token_shape() {
        let t = generate_token();
        assert_eq!(t.len(), 64);
        assert!(t.chars().all(|c| c.is_ascii_hexdigit()));
        assert_ne!(t, generate_token());
    }

    #[test]
    fn parse_ips() {
        let ips = parse_ipv4s("inet 100.101.2.3 netmask 0xffc00000 inet 192.168.1.5");
        assert!(ips.contains(&Ipv4Addr::new(100, 101, 2, 3)));
        assert!(ips.contains(&Ipv4Addr::new(192, 168, 1, 5)));
    }

    #[test]
    fn activity_label_hides_args() {
        let req = json!({"method":"tools/call","params":{"name":"run_code","arguments":{"code":"print('rahasia')"}}});
        let label = activity_label(&req);
        assert_eq!(label, "tools/call · run_code");
        assert!(!label.contains("rahasia"));
    }

    #[test]
    fn error_shape() {
        let e = jsonrpc_error(json!(7), -32000, "gagal");
        assert_eq!(e["id"], json!(7));
        assert_eq!(e["error"]["code"], json!(-32000));
    }

    #[test]
    fn bridge_addrs_localhost_plus_tailnet_only() {
        let addrs = bridge_addrs(&[
            Ipv4Addr::new(100, 123, 58, 86),
            Ipv4Addr::new(192, 168, 1, 5),
            Ipv4Addr::new(100, 123, 58, 86),
        ]);
        let ips: Vec<IpAddr> = addrs.iter().map(|(ip, _)| *ip).collect();
        assert_eq!(
            ips,
            vec![
                IpAddr::V4(Ipv4Addr::LOCALHOST),
                IpAddr::V4(Ipv4Addr::new(100, 123, 58, 86)),
            ]
        );
        assert!(!ips.contains(&IpAddr::V4(Ipv4Addr::UNSPECIFIED)));
    }

    #[test]
    fn header_end_crlf_and_lf() {
        assert_eq!(find_header_end(b"GET / HTTP/1.1\r\nHost: x\r\n\r\n"), Some((23, 4)));
        assert_eq!(find_header_end(b"GET / HTTP/1.1\nHost: x\n\n"), Some((22, 2)));
        assert_eq!(find_header_end(b"GET / HTTP/1.1\r\nHost: x\r\n"), None);
    }

    #[test]
    fn serve_status_parse() {
        let v = json!({
            "TCP": {"443": {"HTTPS": true}},
            "Web": {
                "dreampro.tail0d646d.ts.net:443": {
                    "Handlers": {"/": {"Proxy": "http://127.0.0.1:8765"}}
                }
            }
        });
        assert_eq!(
            serve_https_url(&v).as_deref(),
            Some("https://dreampro.tail0d646d.ts.net")
        );
        assert_eq!(serve_https_url(&json!({})), None);
        let other = json!({"Web": {"x.ts.net:443": {"Handlers": {"/": {"Proxy": "http://127.0.0.1:9999"}}}}});
        assert_eq!(serve_https_url(&other), None);
    }

    #[test]
    fn watcher_anti_flapping() {
        let both = vec!["127.0.0.1:8765".to_string(), "100.123.58.86:8765".to_string()];
        let local_only = vec!["127.0.0.1:8765".to_string()];
        // Deteksi tailnet sesaat kosong: jangan restart/buang listener.
        assert!(!bridge_restart_needed(&both, &local_only, 0));
        // Tailnet terdeteksi tapi belum didengarkan: restart.
        assert!(bridge_restart_needed(&local_only, &both, 0));
        // Sehat: tidak restart. Probe gagal 2x: restart.
        assert!(!bridge_restart_needed(&both, &both, 1));
        assert!(bridge_restart_needed(&both, &both, 2));
        assert!(bridge_restart_needed(&[], &both, 0));
    }

    #[test]
    fn chunked_body_decodes() {
        let raw = b"5\r\nhello\r\n6;ext=1\r\n world\r\n0\r\nX-Trailer: y\r\n\r\n";
        let mut reader = std::io::Cursor::new(raw.to_vec());
        assert_eq!(
            read_chunked_body(&mut reader, 1024).as_deref(),
            Some(&b"hello world"[..])
        );
        assert_eq!(parse_chunk_size("a"), Some(10));
        assert_eq!(parse_chunk_size("zz"), None);
    }
}
