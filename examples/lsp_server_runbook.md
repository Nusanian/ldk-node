# Runbook Operasional `lsp_server` (LSP Nusacoin)

Dokumen ini mencatat cara menjalankan dan merestart server LSP
(`examples/lsp_server.rs`) di VPS produksi, supaya operator mana pun
dapat menjalankannya tanpa bergantung pada ingatan satu orang.

Satu binary melayani **dua instance** yang berjalan berdampingan di
satu VPS. Keduanya node LDK mandiri dengan direktori data, seed, dan
port yang terpisah — jangan pernah tertukar.

| | Testnet | Mainnet |
|---|---|---|
| Direktori | `/root/lsp-test` | `/root/lsp-mainnet` |
| Listen P2P | `0.0.0.0:9738` | `0.0.0.0:9739` |
| Electrum | `127.0.0.1:60009` | `127.0.0.1:50009` |
| Seed | `/root/lsp-test/seed.bin` | `/root/lsp-mainnet/seed.bin` |
| File stop | `/tmp/stop-lsp` (bawaan) | `/tmp/stop-lsp-mainnet` (via `LSP_STOP_FILE`) |
| Alias bawaan | `NUX-LSP-testnet` | `NUX-LSP-mainnet` |
| node_id diawali | `02b69d63…` | `02a3c442…` |

Seed dan isi direktori data adalah **aset yang tidak tergantikan**:
jangan dipindah, jangan dihapus, dan selalu ada backup terverifikasi
sebelum operasi berisiko.

## Perintah start

### Testnet

Instance testnet berjalan hanya dengan empat variabel env; sisanya
memakai bawaan kode (jaringan testnet, token, alias).

```sh
cd /root/lsp-test
rm -f /tmp/stop-lsp
LSP_SEED_PATH=/root/lsp-test/seed.bin LSP_STORAGE=/root/lsp-test LSP_LISTEN=0.0.0.0:9738 LSP_ELECTRUM=127.0.0.1:60009 LSP_CTRL_TOKEN=<dari catatan operator> nohup ./lsp_server >> server.log 2>&1 &
```

### Mainnet

Struktur sama; nilai rahasia (`LSP_TOKEN`, `LSP_PROMISE_SECRET`, dan
keluarga `LSP_PAY_*` bila mode bayar aktif) diisi dari catatan operator
— **jangan tulis nilai rahasia ke dokumen ini**.

```sh
cd /root/lsp-mainnet
rm -f /tmp/stop-lsp-mainnet
LSP_NETWORK=mainnet LSP_LISTEN=0.0.0.0:9739 LSP_ELECTRUM=127.0.0.1:50009 LSP_STORAGE=/root/lsp-mainnet LSP_SEED_PATH=/root/lsp-mainnet/seed.bin LSP_STOP_FILE=/tmp/stop-lsp-mainnet LSP_ANNOUNCE_ADDR=163.245.193.102:9739 LSP_TOKEN=<dari catatan operator> LSP_PROMISE_SECRET=<dari catatan operator> LSP_CTRL_LISTEN=127.0.0.1:19739 LSP_CTRL_TOKEN=<dari catatan operator> nohup ./lsp_server >> server.log 2>&1 &
```

Mode bayar (TopUP) menambahkan `LSP_PAY_FILE`, `LSP_PAY_MAX_NUSAN`
(wajib bila mode bayar aktif), dan `LSP_PAY_ONLY_NODE` sesuai
konfigurasi yang sedang berlaku di instance.

### Aturan perintah start

- `rm -f <file stop>` **wajib** sebelum start: bila file sinyal stop
  masih ada (sisa penghentian sebelumnya), server baru akan langsung
  mati sendiri.
- **Jangan** sertakan variabel sekali-pakai dalam perintah start
  tetap — terutama `LSP_PEER_OPEN` dan `LSP_PEER_OPEN_ANNOUNCED`.
  Keduanya adalah perintah satu kali (buka channel saat start); bila
  terbawa ke start berikutnya, server akan mencoba membuka channel
  lagi.
- `LSP_MAX_FUNDING_NUSAN` tidak perlu diset: tanpa env ini batas
  funding channel masuk adalah tanpa plafon (lihat bagian
  Verifikasi). Isi hanya bila operator sengaja memasang plafon.
- **Mainnet WAJIB `LSP_CTRL_LISTEN=127.0.0.1:19739` DAN
  `LSP_CTRL_TOKEN=<dari catatan operator>`** (testnet cukup token —
  listen-nya sudah bawaan 19738). Tanpa `LSP_CTRL_LISTEN`, API
  kendali mainnet jatuh ke port testnet 19738. Tanpa
  `LSP_CTRL_TOKEN`, API kendali **NONAKTIF** (log: "API kendali
  NONAKTIF") sehingga `/sehat`, `/fail-held-htlc`, dan semua endpoint
  penahan HTLC mati (insiden deploy 10 Des 2026). Token hanya ada di
  env perintah start — sebelum curl endpoint kendali, export dulu
  (`export LSP_CTRL_TOKEN=<dari catatan operator>`) karena shell
  interaktif tidak mengenalnya.

## Menghentikan server

Dua cara yang sah, pilih satu:

1. Graceful: `touch <file stop instance>` — server berhenti sendiri
   dengan bersih. Ingat file ini harus dihapus sebelum start ulang.
2. Sinyal: `kill <PID>` setelah PID diverifikasi (lihat prosedur
   restart).

Jangan menghentikan proses hanya berdasar nomor PID dari ingatan:
selalu cocokkan PID → port → direktori kerja terlebih dahulu.

## Prosedur restart / tukar binary (pola terverifikasi)

1. **Identifikasi** proses instance yang dituju:
   `ss -ltnp | grep <port>` → catat PID; pastikan
   `readlink /proc/<PID>/cwd` menunjuk direktori instance yang benar
   dan `readlink /proc/<PID>/exe` menunjuk binary yang akan ditukar.
2. **Unduh & verifikasi** binary baru di samping yang lama sebagai
   `lsp_server.new`; cocokkan ukuran dan `sha256sum` dengan nilai
   yang diumumkan untuk build tersebut. Jangan lanjut bila beda.
3. **Gerbang gema**: jalankan
   `echo "stop <PID> di <direktori>, tukar binary, start ulang"` dan
   baca kembali teksnya — pastikan instance dan PID yang tertulis
   memang yang dimaksud sebelum langkah destruktif.
4. **Stop** proses (salah satu cara di atas), tunggu sampai port
   kosong: `ss -ltnp | grep <port>` tidak menghasilkan apa-apa.
5. **Tukar** dengan backup bernama tanggal:
   `mv lsp_server lsp_server.bak-<yyyymmdd> && mv lsp_server.new lsp_server && chmod +x lsp_server`
6. **Start** dengan perintah start instance di atas — persis env
   tetapnya, tanpa variabel sekali-pakai.
7. **Verifikasi log**: `tail -15 server.log` (lihat bagian berikut).

Selama jendela restart, dompet ELNUX jaringan terkait tidak bisa
mengirim/menerima Lightning (LSP adalah peer-nya); aplikasi tetap
terbuka, saldo dan riwayat aman, channel dan dana tidak tersentuh
oleh pergantian binary.

## Verifikasi sesudah start

Baris-baris berikut harus muncul di `server.log` instance:

- `[lsp] network=<testnet|mainnet> electrum=<...> listen=<...> storage=<direktori instance>`
- `[lsp] memakai seed file: <path seed instance>`
- `[lsp] batas funding channel masuk: 18446744073709551615 nusan`
  (nilai `u64::MAX` = tanpa plafon; angka lain = plafon dari
  `LSP_MAX_FUNDING_NUSAN`)
- `[lsp] node_id=<node_id instance>` — harus **tetap sama** dengan
  sebelum restart. Node_id berubah berarti seed/direktori salah:
  berhenti dan periksa sebelum melayani apa pun.

## Fail-cepat HTLC tertahan (endpoint kendali)

Endpoint kendali (`X-LSP-CTRL-TOKEN`, loopback saja, port 19738 testnet /
19739 mainnet) untuk me-fail-kan HTLC JIT yang tertahan karena penerima
tak kunjung terkoneksi — jalan keluar off-chain, tanpa menunggu
kedaluwarsa CLTV (yang untuk HTLC intercept **tidak** mem-fail-back
otomatis — terbukti di regtest: HTLC delta-50 ditahan 111 blok melewati
CLTV akhir tanpa fail-back):

```bash
curl -s -X POST http://127.0.0.1:19739/fail-held-htlc \
  -H "X-LSP-CTRL-TOKEN: $LSP_CTRL_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"payment_hash": "<64 heks dari HP pengirim>"}'
```

- `200 {"ok": true, "failed_htlcs": N, "payment_hash": "..."}` — N HTLC
  berhasil di-fail-kan; pengirim melihat "Gagal" dan dananya kembali.
- `404 {"error": "not_held"}` — tidak ada HTLC tertahan untuk hash itu
  (sudah ter-forward, sudah gagal, atau dicegat sebelum proses ini
  berjalan — peta hanya mencatat HTLC yang dicegat sejak proses berjalan).
- `400 {"error": "bad_payment_hash"}` — hash bukan 64 karakter heks.

Peringatan: sesudah di-fail-kan, pembayaran itu **tidak bisa lagi
berhasil** — pengirim harus bayar ulang dengan invoice baru. Pakai hanya
bila penerima memang sudah tidak bisa menerima pembayaran itu (mis.
penerima sudah ganti invoice / pembayaran sudah terlalu lama tertahan).

## Penahan HTLC untuk penerima offline (Fase 1)

Bila penerima sedang offline, LSP menahan HTLC-nya (tidak forward,
tidak fail) sampai penerima kembali terkoneksi, lalu meneruskannya.
Tanpa fitur ini pembayaran ke HP offline langsung gagal; dengan fitur
ini pengirim melihat "Sedang diproses" dan penerima tetap menerima
sesudah online lagi (Fase 2 menambahkan notifikasi FCM agar penerima
tahu ada pembayaran menunggu).

**Cara kerja**

1. Setiap peer yang channel-nya menjadi `ChannelReady` otomatis
   mendapat **hold-SCID** (di-daftarkan di registry, persisten di
   storage node — namespace `"hold"`, kunci `"state"`; dimuat ulang
   saat start, jadi registry selamat dari restart). `ChannelReady`
   tidak terpicu saat peer reconnect ke channel yang sudah ready —
   karena itu LSP juga menyapu peer terkoneksi tiap 60 detik dan
   memastikan masing-masing punya hold-SCID (idempotent).
2. Invoice hold WAJIB memakai hold-SCID itu sebagai route hint
   terakhir (SCID per invoice — tiap invoice yang dibuat sesudah
   register memakai SCID yang terdaftar saat itu). Di jalur intercept
   (`handle_htlc_intercepted`), LSP memeriksa hold-SCID **sebelum**
   logika LSPS2: HTLC dengan SCID terdaftar ditahan; yang lain jalur
   normal/JIT. (SCID JIT dan SCID hold berbeda, jadi tidak bentrok.)
3. Saat peer kembali online, LSP meneruskan HTLC tertahan otomatis
   (poll tiap detik, throttle 5 detik per peer bila percobaan gagal).
4. **Tidak ada fail-back otomatis.** HTLC tertahan yang anggaran
   CLTV-nya habis digagalkan **eksplisit** oleh sweeper (cek tiap 30
   detik): fail bila `tinggi_sekarang >= perkiraan_kedaluwarsa − 12
   blok`, dengan `perkiraan_kedaluwarsa = tinggi_saat_ditahan +
   cltv_delta`. Sweeper memakai `fail_intercepted_htlc` — satu-satunya
   jalan fail-back yang terbukti ada.
5. Catatan HTLC yang sudah selesai di level channel dibersihkan
   (percobaan forward/fail yang menjawab `not found` menghapus
   catatan basi itu); channel yang tertutup membuang catatan HTLC
   tertahan peer itu.

**Aturan invoice hold**

- `cltv_delta` (selisih CLTV masuk−keluar) **wajib ≥ 48 blok**
  (minimum rust-lightning; delta 42/44 ditolak
  `IncorrectCLTVExpiry`); target produksi **144 blok** (~14 jam).
- **Invoice WAJIB memakai delta yang terdaftar bersama SCID-nya**
  (`GET /hold-scid` mengembalikan keduanya; pakai keduanya
  berpasangan). Penahan tidak bisa melihat CLTV asli HTLC
  (`handle_htlc_intercepted` tidak menerima CLTV), jadi perkiraan
  kedaluwarsa sweeper memakai delta terdaftar: invoice dengan delta
  LEBIH KECIL dari yang terdaftar membuat sweeper terlambat
  (HTLC bisa kena force-close on-chain sebelum di-fail), delta LEBIH
  BESAR membuat HTLC di-fail lebih awal dari perlu. Bila butuh delta
  lain, register SCID baru (`POST /hold-scid`) dan pakai SCID itu.
- Delta 44 (nilai JIT produksi) **tetap** — jangan diubah sebelum
  verifikasi versi binary produksi; angka hold dan angka JIT
  terpisah.
- Invoice hold dibuat lewat `receive_via_hold_scid` (route hint ke
  hold-SCID, `min_final_cltv_expiry_delta` = delta yang sama). Fee
  hint harus sama dengan fee channel nyata, kalau tidak forward
  gagal `FeeInsufficient`.

**Alur distribusi SCID** (bagaimana hold-SCID sampai ke pembuat invoice)

1. LSP memastikan hold-SCID tiap peer saat `ChannelReady`
   (idempotent) — tidak perlu register manual.
2. Pembuat invoice (HP penerima / mesin sewa / operator) mengambil
   hold-SCID + delta lewat endpoint kendali
   `GET /hold-scid/<node_id>` — lihat di bawah. Ambil **setiap
   kali** membuat invoice hold (bukan sekali lalu disimpan lama):
   SCID bisa berganti bila di-register ulang.
3. Invoice dibuat dengan SCID + delta itu, lalu dibayar seperti
   biasa. Pembayaran ke invoice yang SCID-nya tidak terdaftar tidak
   ditahan (jalur normal/JIT).

**Endpoint kendali penahan** (semua `X-LSP-CTRL-TOKEN`, loopback saja;
ganti `19739` dengan `19738` untuk testnet):

```bash
# Daftar hold-SCID baru untuk peer (idempotent bila sudah ada).
# cltv_delta opsional, bawaan 144; wajib 48..65535.
curl -s -X POST http://127.0.0.1:19739/hold-scid \
  -H "X-LSP-CTRL-TOKEN: $LSP_CTRL_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"peer_id": "<node id penerima 66 heks>", "cltv_delta": 144}'
# -> 200 {"ok": true, "hold_scid": 123456789, "peer_id": "...", "cltv_delta": 144}

# Ambil hold-SCID + delta peer (untuk pembuat invoice hold).
curl -s http://127.0.0.1:19739/hold-scid/<node id penerima> \
  -H "X-LSP-CTRL-TOKEN: $LSP_CTRL_TOKEN"
# -> 200 {"ok": true, "hold_scid": ..., "peer_id": "...", "cltv_delta": 144}
# -> 404 {"error": "no_hold_scid"} bila peer belum punya hold-SCID

# Daftar semua hold-SCID terdaftar.
curl -s http://127.0.0.1:19739/hold-scids \
  -H "X-LSP-CTRL-TOKEN: $LSP_CTRL_TOKEN"
# -> 200 {"ok": true, "hold_scids": [{"hold_scid": ..., "peer_id": "...", "cltv_delta": 144}]}

# Observabilitas: HTLC yang sedang ditahan (+ umur blok).
curl -s http://127.0.0.1:19739/held-htlcs \
  -H "X-LSP-CTRL-TOKEN: $LSP_CTRL_TOKEN"
# -> 200 {"ok": true, "held": [{"intercept_id": "...", "peer_id": "...",
#      "channel_id": "...", "payment_hash": "...", "amount_msat": 1000000,
#      "held_at_unix_secs": 1765..., "held_at_height": 73835, "cltv_delta": 144,
#      "expiry_height_estimate": 73979, "age_blocks": 3}]}
#    age_blocks = tinggi_sekarang − held_at_height (0 bila chain belum maju).
#    expiry_height_estimate = held_at_height + cltv_delta (perkiraan —
#    CLTV akhir sebenarnya = CLTV masuk − delta; lihat laporan regtest).

# Lepas (teruskan) semua HTLC tertahan milik peer — dipakai operator
# bila auto-release tidak jalan (mis. peer online tapi hold macet).
curl -s -X POST http://127.0.0.1:19739/release-held \
  -H "X-LSP-CTRL-TOKEN: $LSP_CTRL_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"peer_id": "<node id penerima 66 heks>"}'
# -> 200 {"ok": true, "released": N, "errors": [...]}

# Lepas SATU HTLC tertahan berdasarkan catatan operator (berguna
# pasca-restart bila catatan held sempat hilang — HTLC-nya sendiri
# selamat di ChannelManager).
curl -s -X POST http://127.0.0.1:19739/release-one \
  -H "X-LSP-CTRL-TOKEN: $LSP_CTRL_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"intercept_id": "<64 heks>", "peer_id": "<66 heks>", "amount_msat": 1000000}'
# -> 200 {"ok": true} / 500 {"error": "release_one_failed", ...}

# Alamat funding on-chain LSP (untuk lab / top-up manual).
curl -s http://127.0.0.1:19739/address \
  -H "X-LSP-CTRL-TOKEN: $LSP_CTRL_TOKEN"
# -> 200 {"ok": true, "address": "nu1q..."}
```

**Log** — cari `[hold]` di `server.log`: `[hold] HTLC HELD`,
`[hold] auto-release`, `[hold] sweeper`, `[hold] hold-SCID ... tersedia`.

**Batasan yang diketahui**

- Peta `HeldHtlcMap` (dipakai `/fail-held-htlc`) tetap hanya memori —
  hanya mencatat HTLC yang dicegat sejak proses berjalan; registry
  hold-SCID + tabel held Fase 1 persisten, HTLC-nya sendiri selamat di
  `ChannelManager` melewati restart.
- MPP belum diuji di lab 2-node; batas atas tumpukan HTLC di atas 5
  belum diukur; titik force-close on-chain untuk HTLC yang kedaluwarsa
  belum diukur.

## Referensi

- Seluruh variabel `LSP_*` beserta bawaan dan artinya didokumentasikan
  di komentar kepala `examples/lsp_server.rs` — sumber kebenaran untuk
  perilaku binary.
- Binary rilis diambil dari release `lsp-server-release` repo ini.
  Bila GitHub Actions repo nonaktif, binary dibangun lokal dari branch
  `nux-spike` (`cargo build --release --example lsp_server`, lalu
  `strip`) dan diunggah sebagai aset release; umumkan ukuran +
  sha256-nya bersama build.
