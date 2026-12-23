# Gamerz

Jembatan biar **Muse bisa bangun model/script langsung di Roblox Studio**
di Mac kamu. Konsepnya mirip MuStudio (Windows), ini versi Mac Intel.

Cara kerjanya singkat: Gamerz jalanin bridge kecil di Mac kamu
(port 8765, wajib token). Muse masuk lewat **Tailscale** (jaringan
pribadi, bukan internet umum), request-nya diteruskan ke
**StudioMCP** — server MCP bawaan Roblox Studio. Kamu bisa pantau
semua request di panel Aktivitas.

## Cara pasang (tanpa npm, tanpa Terminal)

1. Unduh `Gamerz-0.1.0-macOS-x64.dmg` dari halaman Releases.
2. Buka DMG-nya, seret **Gamerz** ke folder **Applications**.
3. Pertama kali buka: **klik kanan ikon Gamerz > Open** (aplikasi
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
5. Di Gamerz klik **Aktifkan serve** (biar bridge bisa diakses
   HTTPS lewat alamat MagicDNS Mac kamu).
6. Kasih **alamat MagicDNS** yang tampil di Gamerz ke Zoe.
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

## Batas jujur (versi 0.1.0)

- **Belum terbukti di Mac pemilik**: StudioMCP menjawab, Tailscale
  nyambung, dan Muse masuk dari luar — ketiganya baru terbukti
  setelah langkah setup di atas dijalankan di Mac tersebut. Yang
  sudah terbukti: aplikasi ter-compile di CI dan unit test lolos.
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

- `GET /health` — tanpa token, info minimal.
- `POST /mcp` — token via `Authorization: Bearer <token>` atau
  `X-API-Key: <token>`, body JSON-RPC MCP diteruskan ke StudioMCP
  (stdio), respons dikembalikan apa adanya.
