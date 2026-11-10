# Deploy ke VPS

## 1. Build binary Linux

Build di Mac lewat Docker supaya VPS tidak perlu meng-compile. Build Rust
dengan alloy butuh RAM beberapa GB. Sesuaikan `--platform` dengan arsitektur
VPS (`uname -m`: `x86_64` → `linux/amd64`, `aarch64` → `linux/arm64`).

```sh
cd polymm
docker run --rm --platform linux/amd64 -v "$PWD":/src -w /src rust:1-bookworm \
  cargo build --release --target-dir target/linux
# hasil: target/linux/release/polymm
```

Image `bookworm` (glibc 2.36) cocok untuk Debian 12 dan Ubuntu 22.04 ke atas.

## 2. Pasang di VPS

```sh
ssh root@VPS 'mkdir -p /opt/polymm/data'
scp target/linux/release/polymm root@VPS:/opt/polymm/polymm
scp .env.example root@VPS:/opt/polymm/.env      # lalu edit di VPS
scp deploy/polymm-paper.service root@VPS:/etc/systemd/system/
ssh root@VPS 'chmod 600 /opt/polymm/.env && systemctl daemon-reload'
```

Untuk paper, `.env` tidak butuh private key. Isi `POLYMM_ASSETS`, `POLYMM_K`,
`POLYMM_MAX_COST_PER_MARKET`, dan `POLYMM_DAILY_LOSS_LIMIT` dengan nilai yang
nanti juga dipakai saat live, supaya hasil paper bisa dibandingkan.

## 3. Cek jaringan sebelum start

DNS Polymarket diblokir di jaringan Indonesia (ISP mengarahkan `gamma-api` ke
halaman blokir). Kalau VPS berada di Indonesia, cek dulu:

```sh
curl -s https://polymarket.com/api/geoblock          # harus JSON, blocked:false
curl -s https://gamma-api.polymarket.com/markets?limit=1 | head -c 80
curl -s https://clob.polymarket.com/version          # {"version":2}
timedatectl | grep synchronized                      # jam harus sinkron
```

Kalau gamma/clob tidak mengembalikan JSON, aktifkan DNS terenkripsi di
systemd-resolved, lalu ulangi pengecekan di atas:

```sh
mkdir -p /etc/systemd/resolved.conf.d
cat > /etc/systemd/resolved.conf.d/dot.conf <<'EOF'
[Resolve]
DNS=1.1.1.1#cloudflare-dns.com 1.0.0.1#cloudflare-dns.com
DNSOverTLS=yes
EOF
systemctl restart systemd-resolved
```

## 4. Jalankan

```sh
systemctl enable --now polymm-paper
journalctl -u polymm-paper -f            # log live
/opt/polymm/polymm report                # ringkasan (jalankan di /opt/polymm)
```

`polymm report` membaca `POLYMM_DATA_DIR` dari environment. Jalankan dari
`/opt/polymm` dengan `.env` yang sama, misalnya
`cd /opt/polymm && set -a && . ./.env && set +a && ./polymm report`.

## 5. Sebelum live

1. `polymm balance` untuk mengecek login, saldo pUSD, dan allowance.
2. `polymm smoke --confirm` untuk menjalankan semua jalur live terhadap
   exchange: login, heartbeat, sign + post batch, list, lookup, cancel by id,
   cancel market, trade history, dan rantai heartbeat. Risikonya maksimal dua
   bid 5 share di 1¢ (~$0,10). Semua langkah harus `PASS`.
3. Baru setelah itu `live --confirm`, dengan service terpisah dan batas kecil.

## Railway

Repo ini sudah punya `Dockerfile`, dan Railway memakainya otomatis. Jangan
pakai builder bawaan Railway: builder itu memakai Rust 1.85, sedangkan
dependensi butuh 1.91+. Itu penyebab build pertama gagal.

- **Start command:** sudah diatur di `Dockerfile` (`polymm paper`). Untuk live,
  set Custom Start Command service menjadi `polymm live --confirm`.
- **Volume:** wajib terpasang di `/data`. Tanpa volume, ledger dan file pending
  hilang setiap redeploy, dan kill switch ikut ter-reset.
- **Variabel:** isi `POLYMM_*` di tab Variables. Untuk live juga
  `POLYMARKET_PRIVATE_KEY`, `POLYMM_WALLET=deposit`, dan `POLYMM_FUNDER`. Jangan
  isi private key di repo.
- **Domain/port:** tidak perlu, karena bot ini worker tanpa HTTP server.
- **Ringkasan hasil:** `railway ssh` ke service, lalu jalankan `polymm report`.
