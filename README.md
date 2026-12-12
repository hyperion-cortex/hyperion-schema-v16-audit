# HYPERION CORTEX — Binance Deep L2 & Historical Tick Dataset (Schema v16 | C++26 Zero-Trust)

Zero-copy C++26 specification and Apache Parquet (ZSTD level 6) conversion SDK for our production Binance USD-M Futures, COIN-M, and Spot market dataset.

## 1. Repository Contents
* `hyperion_schema_v16.hpp` — Exact 80-byte binary record layout (`L2EventHeader`), `PriceLevel` alignment, and hardware SSE4.2 Castagnoli `CRC32C` (`_mm_crc32_u64`).
* `hyperion_parquet_zstd.cpp` — Deterministic C++26 (`-std=c++26 -O3`) memory-mapped (`mmap`) reader and Apache Arrow/Parquet (`ZSTD` level 6) exporter.
* `verify_audit_pack.sh` — Single-command Zero-Trust verification script (downloads the 300.63 MiB audit pack from Cloudflare R2, verifies root SHA-256, audits all internal files against `SHA256SUMS`, and checks C++26 header compilation).

## 2. Verified Dataset Specifications
* **Live Deep L2 & Multi-Stream Capture (`hyperion_downloader_live v35` | 64 Active Assets):** `218.00+ GiB` across `23,228+` segments (continuous 24/7 capture). Records uncapped differential depth deltas (up to 1,000 price levels per side during peak volatility), snapshots, `bookTicker`, trades, open interest, mark price, liquidations, Spot, and COIN-M streams with hardware `CLOCK_MONOTONIC` & `CLOCK_REALTIME` (ns) and strict sequence IDs (`U`, `u`, `pu`).
* **Historical Tick Archive (`hyperion_downloader v20.3` | 2017 – Present | 45+ Active Pairs):** `377.77+ Billion` verified rows (`3.81 TB+` uncompressed / `2.32 TiB+` compressed across `522.04K` validated files) spanning 8 historical data classes across core USDT & USDC pairs.
* **Three-Layer Cryptographic Proof & Honest Gap Indexing:** Hardware `CRC32C` per record, 5-engine linear SHA-256 chain (`Native AVX2 + HACL* + WolfSSL + AWS-LC + BLAKE2b-256`), per-epoch Merkle trees (`merkle_manifest.bin`), and explicit `#HYPERION_GAPLOG_V17` session boundary logs (zero synthetic interpolation).

## 3. Direct Audit Pack Download (Cloudflare R2 Edge — 300.63 MiB)
* **Direct Archive Download (`315,228,160` bytes):**  
  `https://pub-c0404f41e992441e9aff663bedb1fe34.r2.dev/hyperion_hft_zero_trust_audit_v2.tar`
* **SHA-256 Checksum File:**  
  `https://pub-c0404f41e992441e9aff663bedb1fe34.r2.dev/hyperion_hft_zero_trust_audit_v2.tar.sha256`
* **Expected SHA-256:**  
  `ccfb74d25842e2f102ccc7931c41ea827c34dddef012fb5514c92e9639294de9`

### Quick Verification Command
```bash
git clone https://github.com/hyperion-cortex/hyperion-schema-v16-audit.git
cd hyperion-schema-v16-audit
chmod +x verify_audit_pack.sh
./verify_audit_pack.sh
```

## 4. Commercial Inquiry (Internal R&D Dataset Copy)
* **Standard Perpetual Dataset Copy (`2.54+ TiB` Full Archive + C++26 SDK):** `$5,900 USD` (one-time fee, unlimited internal R&D usage, zero recurring subscriptions).
* **Founding Desk Allocation (First 3 Research Teams):** `$2,900 USD` (one-time fee in exchange for brief technical feedback after validating the 300.63 MiB Audit Pack).

Contact: `farrukhy2024@gmail.com`
