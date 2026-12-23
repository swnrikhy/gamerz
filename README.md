# Gamerz 3 (0.1.2)

Jembatan biar **Muse bisa bangun model/script langsung di Roblox Studio**
di Mac kamu. Konsepnya mirip MuStudio (Windows), ini versi Mac Intel.

Cara kerjanya singkat: Gamerz jalanin bridge kecil di Mac kamu
(port 8765, wajib token). Muse masuk lewat **Tailscale** (jaringan
pribadi, bukan internet umum), request-nya diteruskan ke
**StudioMCP** — server MCP bawaan Roblox Studio. Kamu bisa pantau
semua request di panel Aktivitas.

## Cara pasang (tanpa npm, tanpa Terminal)

1. Unduh DMG Gamerz 3 dari halaman Releases (build terbaru).
2. Buka DMG-nya, seret **Gamerz 3** ke folder **Applications**. Ini berdampingan dengan Gamerz lama, tidak menimpanya.
3. **Tutup Gamerz lama dulu** sebelum membuka Gamerz 3 — port bridge-nya sama (8765), jadi tidak bisa jalan barengan. Token tetap sama.
4. Pertama kali buka: **klik kanan ikon Gamerz 3 > Open** (aplikasi
   belum ditandatangani Apple, jadi macOS minta konfirmasi sekali).
   Kalau tetap diblokir: System Settings > Privacy & Security >
   Open Anyway.

Gamerz tidak menimpa Z Deck — beda aplikasi, beda data.

## Cara setup

Buka Gamerz, ikuti checklist-nya. Intinya:

1. Pasang **Roblox Studio**, buka, login akunmu.
2. Di Studio aktifkan MCP: **Assistant > … > Manage MCP Servers >
   Enable Studio as MCP server**.
3. Klik **Tes StudioMCP** di Gamerz. Kalau muncul daftar tool,
   sisi Mac beres.
4. Pasang **Tailscale** dari tailscale.com/download/mac, login pakai
   akunmu sendiri, nyalakan sampai status **Connected**.
5. HTTPS (`tailscale serve`) diaktifkan **otomatis** oleh Gamerz,
   tanpa Terminal. Tunggu checklist **HTTPS aktif** hijau.
6. Kasih **alamat HTTPS** yang tampil di Gamerz ke Muse.
   **Token jangan dikirim lewat chat** — token dimasukkan lewat
   halaman aman yang disiapkan Zoe.
7. Setelah Muse terhubung, request-nya kelihatan di panel
   **Aktivitas** (isi script tidak ditampilkan).

## Keamanan

- Bridge hanya dengar di localhost + alamat Tailscale Mac ini,
  tidak dibuka ke internet umum.
- Semua request wajib token (acak, tersimpan dengan izin 0600 di
  folder data aplikasi). Token tidak pernah masuk log/aktivitas.
- Saklar bridge bisa dimatikan kapan saja; checklist nunjukin status
  apa adanya.
- `GET /health` tanpa token hanya kasih info minimal (aplikasi
  hidup / StudioMCP ada), tidak ada data sensitif.

## Batas jujur (versi 0.1.2)

- **Sudah terbukti di Mac pemilik (0.1.0)**: StudioMCP menjawab
  (49 tool) dan Tailscale terhubung. **Belum terbukti**: Muse
  masuk dari luar lewat bridge — 0.1.0 gagal di situ (koneksi dari
  Tailscale kosong/putus). 0.1.1 memperbaiki thread listener yang
  bisa mati sendiri, rebind otomatis alamat tailnet, dan parsing
  HTTP (100-continue/chunked); buktinya baru ada setelah dicoba
  lagi dari Muse lain lewat Tailscale. 0.1.2 memperbaiki socket
  hasil accept yang bisa ikut non-blocking di macOS (request dari
  Tailscale ditutup kosong sebelum datanya sampai), watcher
  anti-flapping + self-probe /health, dan `tailscale serve`
  diaktifkan otomatis tanpa Terminal; buktinya tetap setelah
  dicoba lagi dari Muse lain lewat Tailscale.
- Deteksi "MCP aktif" tidak bisa dibaca langsung dari Studio;
  statusnya dianggap beres setelah Tes StudioMCP / request pertama
  berhasil.
- DMG belum ditandatangani/notarisasi Apple (klik kanan Open).
- Mac Intel saja (x64). Roblox Studio + Tailscale harus jalan
  selama Muse mau bangun.

## Buat pengembang

Tauri 2, UI statis di `src/`, Rust di `src-tauri/src/lib.rs`.
Build DMG lewat GitHub Actions (`.github/workflows/build-macos.yml`),
ikon digenerate di CI dari base64 (`scripts/make-icon.mjs`) supaya
repo teks saja.

Endpoint bridge:

- `GET /` atau `GET /health` — tanpa token, info minimal
  (termasuk alamat yang benar-benar didengarkan).
- `POST /mcp` — token via `Authorization: Bearer <token>` atau
  `X-API-Key: <token>`, body JSON-RPC MCP diteruskan ke StudioMCP
  (stdio), respons dikembalikan apa adanya.
