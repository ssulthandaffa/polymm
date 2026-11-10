# polymm

Bot market maker untuk market crypto 5 menit Polymarket (BTC, ETH, SOL Up/Down).
Strategi ini rekonstruksi dari wallet `pspspsps5`
(`0xb0f85baa97990910a3e8ac2b4a58a322f01ecef5`), berdasarkan data on-chain
10 Okt sampai 10 Nov 2026.

## Strategi

Untuk setiap market 5 menit, per aset:

1. Mulai di detik `POLYMM_START_S` (default 15) setelah market dibuka.
2. Tiap `POLYMM_REFRESH_MS` (default 3 detik):
   - Baca orderbook UP dan DOWN. Order milik sendiri dikeluarkan dari hitungan,
     supaya bot tidak mengejar harganya sendiri.
   - Untuk setiap sisi, pasang bid dari harga bid terbaik orang lain turun sampai
     `POLYMM_MIN_PRICE`, satu order per sen. Ukurannya
     `shares = K / (p * (1 - p))`.
   - Order yang levelnya masih diinginkan dibiarkan, supaya posisi antreannya tidak
     hilang. Level yang sudah keluar dari ladder dibatalkan. Level yang kosong,
     termasuk yang baru saja terisi, dipasang ulang.
3. Di detik `POLYMM_STOP_S` (default 240), semua order market itu dibatalkan,
   lalu bot mengecek bahwa tidak ada order yang tersisa. Kalau gagal, bot
   mencoba lagi tiap 2 detik sampai 5 detik sebelum market tutup. Setelah itu
   bot membatalkan semua order di akun.
4. Posisi ditahan sampai market selesai, tidak pernah dijual. Setelah resolusi,
   PnL dicatat dan sisi yang menang di-redeem (khusus wallet EOA).

Semua order bersifat **post-only** (selalu maker). Di market ini fee hanya
dikenakan ke taker (`feeSchedule.takerOnly = true`), dan maker mendapat rebate
20% dari fee taker.

### Bukti rekonstruksi

| Pola | Data wallet referensi |
|---|---|
| Rumus ukuran | Share per level = 3,5 / (p(1-p)) pada 2-7 Nov, persis di semua harga |
| K berubah | 2,6 (10 Okt-1 Nov), 3,5 (2-7 Nov), 1,3 (sejak 9 Nov) |
| Jendela waktu | Fill pertama sekitar detik 30, tidak pernah lewat detik 245 |
| Refresh | Jeda isi ulang mengumpul di kelipatan 3 detik |
| Maker | Semua sampel transaksi on-chain: bot = maker |
| Tidak pernah jual | 0 SELL dari 107.690 transaksi |

Rumus `K / (p(1-p))` adalah profil kedalaman market maker LMSR dengan
parameter `b = K / tick`.

## Peringatan sebelum live

- **Data menunjukkan strategi ini tipis edge-nya.** Hasil 31 hari wallet
  referensi: +$12,4 ribu trading dan +$2,6 ribu rebate, dari perputaran modal
  $810 ribu (ROI 1,66%). Ada hari rugi -$5,2 ribu. Fill di 30-90¢ rata-rata
  rugi karena adverse selection. Untungnya datang dari fill di bawah 30¢.
- **Kebutuhan modal.** Jalankan `cargo run -- ladder 0.50`. Dengan K = 1,3,
  satu market (dua sisi) butuh sekitar $179 kalau seluruh ladder antre, atau
  $536 untuk 3 aset. `POLYMM_MAX_COST_PER_MARKET` mempertahankan level yang
  paling dekat ke harga teratas selama masih muat. Level yang terlalu mahal
  dilewati, dan level yang lebih murah tetap dipasang. `POLYMM_MAX_PRICE=0.30`
  membatasi bot ke zona murah saja.
- **Mode paper itu optimis.** Simulator tidak memodelkan antrean dan menganggap
  level yang hilang saat ada trade di harga itu sebagai terisi. Gunakan untuk
  memastikan sistem jalan, bukan untuk memperkirakan profit.
- **Polymarket diblokir DNS di jaringan Indonesia** (gamma-api mengarah ke IP
  ISP). Jalankan lewat VPN, misalnya Cloudflare WARP, atau dari VPS di luar negeri.
  Endpoint geoblock melaporkan Indonesia `blocked: false`.

## Pemakaian

```sh
cp .env.example .env        # isi sesuai kebutuhan
cargo build --release

./target/release/polymm ladder 0.50      # simulasi ladder dan modal, tanpa jaringan
./target/release/polymm paper            # data live, order simulasi
./target/release/polymm report [paper|live]  # ringkasan ledger per hari dan per aset
./target/release/polymm balance          # cek saldo dan allowance pUSD (butuh key)
./target/release/polymm smoke --confirm  # uji semua jalur live, risiko ~$0,10
./target/release/polymm live --confirm   # uang sungguhan
./target/release/polymm cancel-all       # darurat: batalkan semua order
```

Deploy ke VPS: lihat [`deploy/README.md`](deploy/README.md).

### Kenapa paper saja tidak cukup

Mode paper tidak pernah login, menandatangani, mengirim, mencari, atau
membatalkan order. Paper berhari-hari pun tidak membuktikan mode live jalan.
`polymm smoke --confirm` menjalankan semua jalur itu terhadap exchange
sungguhan dengan dua bid 5 share di 1¢, lalu membersihkannya. Jalankan setiap
kali ada perubahan key, wallet, versi bot, atau pengumuman perubahan API dari
Polymarket.

Log detail: `RUST_LOG=polymm=debug`. Hasil tiap market yang punya fill
disimpan di `data/<paper|live>-markets.jsonl`. Market tanpa fill tidak dicatat.

### Pengaman di mode live

- **Kill switch harian.** Bot berhenti pasang order kalau
  `PnL hari ini (UTC) - kerugian terburuk market yang belum settle` mencapai
  `-POLYMM_DAILY_LOSS_LIMIT`. Kerugian terburuk satu market adalah
  `modal - min(share UP, share DOWN)`, karena pasangan UP+DOWN pasti dibayar
  $1. Kill switch dicek di setiap siklus refresh. Begitu aktif, order di market
  yang sedang berjalan langsung ditarik dan market berikutnya dilewati. Rugi
  bisa sedikit melewati batas, paling banyak sebesar order yang masih antre di
  market-market yang sedang berjalan. Resolusi di Gamma biasanya butuh
  beberapa menit, jadi kerugian terburuk market sebelumnya masih ikut terhitung
  saat market berikutnya dibuka. Kalau `POLYMM_DAILY_LOSS_LIMIT` lebih kecil
  dari `aset x POLYMM_MAX_COST_PER_MARKET`, bot memberi peringatan saat start,
  karena fill satu sisi di semua aset bisa menghentikan bot dalam satu market.
- **Restart aman.** Total per hari dibaca ulang dari ledger. Market yang belum
  settle disimpan di `data/<mode>-pending.json` (ditulis atomik dan di-fsync).
  Saat start, market yang masih bisa dikutip diserahkan ke loop asetnya,
  sehingga market itu di-settle sekali dengan fill dari kedua run. Market
  lainnya langsung di-settle ulang (live: dari riwayat trade exchange). Setiap
  market hanya dicatat sekali di ledger, juga lintas restart. Kalau fill tidak
  terbaca sampai 1 jam, market di-settle memakai estimasi. Kalau resolusi atau
  market-nya tidak ditemukan dalam 1 jam, market dicatat sebagai rugi penuh
  (`resolved: false`).
- **Batas modal per market.** `POLYMM_MAX_COST_PER_MARKET` menghitung modal
  yang sudah terisi ditambah yang masih antre. Angka terisi diambil dari data
  order exchange. Order yang hilang dari daftar dicek status akhirnya
  (`matched` atau `canceled`), dan hanya dianggap terisi penuh kalau
  pengecekan itu gagal. Tiap 5 siklus (sekitar 15 detik) riwayat trade dipakai
  sebagai lantai: total = maks(riwayat trade, data order), tidak pernah
  dijumlah dan tidak pernah turun. Ini menangkap fill sebelum restart dan fill
  parsial pada order yang kemudian dibatalkan.
- **Heartbeat CLOB.** Bot menjalankan loop heartbeat sendiri, karena loop
  bawaan SDK tidak pulih dari mismatch ID. Heartbeat dikirim tiap 5 detik.
  Kalau satu balasan hilang dan server membalas `400 Invalid Heartbeat ID`, bot
  memakai ID yang diharapkan server dan langsung mengirim ulang. Exchange
  membatalkan semua order kalau 10 detik tanpa heartbeat yang diterima. Bot
  baru mulai mengutip setelah heartbeat pertama diterima, dan menarik ladder
  kalau heartbeat terakhir yang diterima dikirim lebih dari 9 detik lalu. Satu
  heartbeat yang timeout beserta retry-nya masih masuk dalam batas itu. Waktu
  dicatat saat request dikirim, memakai jam monotonik. Kalau proses mati,
  heartbeat berhenti dan exchange membatalkan order yang tersisa.
- **Rate limit.** Exchange membatasi order per signer (tier Standard: 40/detik,
  burst 60, dan satu batch ditolak utuh kalau token kurang). Bot memakai
  budget bersama untuk semua aset (30/detik, burst 45), mengirim UP dan DOWN
  bergantian, dan berhenti mengirim selama 5 detik setelah 429, 425 (matching
  engine restart), atau 503.
- **Allowance dan saldo.** Saat start dan tiap 15 menit, bot me-refresh cache
  balance/allowance di exchange (order dari Deposit Wallet ditolak sampai cache
  ini terisi) dan mencatat saldo pUSD bebas. Bot menolak start kalau saldo 0,
  dan memberi peringatan kalau saldo kurang dari
  `aset x POLYMM_MAX_COST_PER_MARKET`. Kemenangan di Deposit/Proxy/Safe wallet
  tidak di-redeem otomatis, jadi saldo bebas berkurang seiring market settle.
  Kalau order terus ditolak karena saldo atau allowance, bot mencatat error
  yang menyarankan redeem di UI Polymarket.
- **Atribusi fill.** Fill dihitung milik bot kalau leg maker-nya membawa API
  key bot atau alamat maker (funder). Kalau riwayat trade menunjukkan fill
  lebih sedikit daripada data order, settle memakai angka yang lebih besar
  dan mencatat peringatan, supaya kerugian tidak pernah hilang dari kill switch.
- **Ctrl-C / SIGTERM** menghentikan loop, menarik order di market yang sedang
  berjalan dan mengonfirmasi dua kali sudah kosong (fallback: cancel-all), lalu
  menunggu sampai 10 menit supaya market yang menunggu resolusi tercatat.
  Ctrl-C kedua melewati penungguan ini. Market yang terlewat tetap tersimpan
  di file pending dan di-settle saat start berikutnya. Di systemd atau docker,
  naikkan grace period stop (`TimeoutStopSec=660`, `docker stop -t 660`),
  atau biarkan restart berikutnya yang menyelesaikan settle.
- **Timeout.** Setiap siklus dibatasi 8 detik dan setiap request 5 detik,
  termasuk pencocokan trade. Semuanya dipotong di deadline stop. Saat stop,
  bot memastikan order sudah kosong dua kali dengan jeda 1,5 detik, karena
  order yang sedang dikirim bisa mendarat setelah pembatalan.
- **Cek jam.** Bot menolak start kalau jam lokal selisih lebih dari 2 detik
  dari server CLOB.
- `polymm balance` dan `polymm cancel-all` tidak mengirim heartbeat, jadi
  aman dijalankan di samping bot yang sedang berjalan dengan key yang sama.
  `polymm smoke` menolak berjalan kalau ada order terbuka di akun, atau kalau
  ada proses lain yang mengirim heartbeat dengan API key yang sama (misalnya
  bot live yang sedang berjalan). Smoke hanya membatalkan order miliknya sendiri.

### Wallet

- `POLYMM_WALLET=eoa`: private key itu sendiri yang memegang pUSD dan posisi.
  Auto redeem jalan, dan butuh sedikit POL untuk gas. Wallet perlu approval pUSD
  dan CTF untuk exchange. Bot ini tidak mengurus approval, dan daftar spender
  yang tepat untuk CLOB v2 belum diverifikasi dari dokumentasi resmi (exchange
  V2 di SDK: `0xE111180000d2663C0091e4f400237545B87B996B`). Cek dengan
  `polymm balance` sebelum live.
- `POLYMM_WALLET=deposit`: tipe default untuk akun Polymarket yang dibuat
  sejak 4 Mei 2026. Dana dan posisi berada di Deposit Wallet (smart contract),
  dan order ditandatangani oleh owner-nya dengan signature type 3 (EIP-1271).
  `POLYMARKET_PRIVATE_KEY` adalah key owner, dan `POLYMM_FUNDER` wajib diisi
  alamat Deposit Wallet. Cara mengeceknya: `owner()` pada kontrak Deposit Wallet
  harus mengembalikan alamat owner. Redeem dilakukan dari UI Polymarket.
- `POLYMM_WALLET=proxy` atau `safe`: akun Polymarket lama. Alamat funder
  diturunkan otomatis dari key, atau diisi lewat `POLYMM_FUNDER`. Redeem
  dilakukan dari UI Polymarket.
- Relayer API Key (Settings → API Keys) **tidak** dipakai bot ini. Key itu hanya
  mengizinkan operasi wallet tanpa gas (deploy, approval, otorisasi session
  key). Untuk menandatangani order tetap dibutuhkan private key.

## Stack

Rust, `polymarket_client_sdk_v2` 0.9 (CLOB v2, collateral pUSD), Gamma API untuk
mencari market lewat slug `<aset>-updown-5m-<unix_start>`.

| File | Isi |
|---|---|
| `src/ladder.rs` | Rumus ukuran order dan pemotongan budget (fungsi murni, ada test) |
| `src/engine.rs` | Loop per aset: siklus market, diff order, settle |
| `src/venue.rs` | Venue paper (simulasi) dan live (CLOB) |
| `src/book.rs` | Tampilan orderbook tanpa order sendiri |
| `src/market.rs` | Lookup market dan resolusi lewat Gamma |
| `src/ledger.rs` | Ledger JSONL dan kill switch harian |
| `src/redeem.rs` | Redeem posisi menang lewat kontrak CTF (EOA) |
