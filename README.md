# PONS Radar — Cara Deploy Sendiri

Radar launch token PONS di Robinhood Chain: feed launch baru live, trending 1 jam,
deteksi sniper, panel detail per token. Data live dari RPC publik Robinhood +
DexScreener API. Tanpa login, tanpa wallet, tanpa API key.

## Isi file ini

- `index.html` — halaman utama
- `app.js` — logika radar (sudah termasuk perbaikan rate-limit RPC: batch max 10,
  retry otomatis kalau kena 429, feed tampil duluan)
- `styles.css` — tampilan
- `README.md` — file ini (boleh dihapus, tidak dipakai situs)

## Cara deploy (Netlify, pakai email saja — tidak perlu GitHub)

1. Buka https://app.netlify.com/signup — daftar/login pakai **email + password**.
2. Buka https://app.netlify.com/drop
3. Drag folder hasil unzip file ini (atau file zip-nya langsung) ke area drop.
4. Tunggu deploy selesai — kamu dapat link, contoh: `https://pons-radar.netlify.app`
5. Buka link itu. Saat pertama dibuka, feed terisi bertahap sekitar 30 detik
   (nama token muncul menyusul — itu normal, RPC publiknya membatasi kecepatan).
   Kalau status sudah "RPC OK · N launches loaded", berarti jalan.

## Ganti nama situs (opsional)

Di Netlify: buka situsnya → Site configuration → Site details → Change site name.

## Catatan

- Tombol "Open on pons.family" di panel token mungkin tidak terbuka di beberapa
  jaringan (domain pons.family bermasalah) — link DexScreener dan Blockscout jalan.
- Jangan mengubah `app.js` kalau tidak perlu — perbaikan rate-limit sudah di dalamnya.
- Kalau Netlify minta upgrade / kehabisan kredit gratis, tunggu reset siklus
  berikutnya atau deploy di host statis lain (Cloudflare Pages / GitHub Pages /
  Vercel) dengan cara yang sama: upload ketiga file ini.
