#include "hyperion_schema_v16.hpp"
#include <arrow/api.h>
#include <arrow/io/api.h>
#include <parquet/arrow/writer.h>
#include <array>
#include <charconv>
#include <cstdio>
#include <cstring>
#include <fcntl.h>
#include <print>
#include <string>
#include <string_view>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

using namespace hyperion::v16;

static inline int64_t to_fixed_1e8(int64_t raw, uint8_t scale) noexcept {
    static constexpr std::array<int64_t, 19> kPow10 = {
        1LL, 10LL, 100LL, 1000LL, 10000LL, 100000LL, 1000000LL, 10000000LL, 100000000LL,
        1000000000LL, 10000000000LL, 100000000000LL, 1000000000000LL, 10000000000000LL,
        100000000000000LL, 1000000000000000LL, 10000000000000000LL, 100000000000000000LL, 1000000000000000000LL
    };
    if (scale == 8) return raw;
    if (scale < 8) return raw * kPow10.at(8 - scale);
    if (scale <= 18) return raw / kPow10.at(scale - 8);
    return 0;
}

static inline int64_t parse_decimal_1e8(std::string_view sv) noexcept {
    bool neg = false;
    if (!sv.empty() && sv.front() == '-') { neg = true; sv.remove_prefix(1); }
    const size_t dot = sv.find('.');
    int64_t whole = 0, frac = 0;
    if (dot == std::string_view::npos) {
        std::from_chars(sv.data(), sv.data() + sv.size(), whole);
    } else {
        std::from_chars(sv.data(), sv.data() + dot, whole);
        std::string_view fsv = sv.substr(dot + 1);
        std::array<char, 8> buf = {'0','0','0','0','0','0','0','0'};
        const size_t n = fsv.size() < 8 ? fsv.size() : 8;
        std::memcpy(buf.data(), fsv.data(), n);
        std::from_chars(buf.data(), buf.data() + 8, frac);
    }
    const int64_t res = whole * 100000000LL + frac;
    return neg ? -res : res;
}

int export_bin(const std::string& in_bin, const std::string& out_pq) {
    int fd = ::open(in_bin.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0) return -1;
    struct stat st{};
    if (::fstat(fd, &st) != 0 || st.st_size < static_cast<off_t>(sizeof(L2Event))) { ::close(fd); return -2; }
    const size_t fsize = static_cast<size_t>(st.st_size);
    const auto* base = static_cast<const uint8_t*>(::mmap(nullptr, fsize, PROT_READ, MAP_PRIVATE | MAP_POPULATE, fd, 0));
    ::close(fd);
    if (base == MAP_FAILED) return -3;

    arrow::UInt32Builder b_magic, b_sym, b_crc;
    arrow::UInt64Builder b_mono, b_wall, b_ex_ms, b_tr_ms, b_uf, b_ul, b_pu, b_snap;
    arrow::UInt16Builder b_bc, b_ac;
    arrow::Int64Builder b_bid_1e8, b_bid_q_1e8, b_ask_1e8, b_ask_q_1e8, b_raw_bid, b_raw_ask;
    arrow::UInt8Builder b_bid_ps, b_ask_ps;

    size_t off = 0, rows = 0;
    while (off + sizeof(L2Event) <= fsize) {
        const auto* ev = reinterpret_cast<const L2Event*>(base + off);
        const size_t n_lvls = static_cast<size_t>(ev->bid_count) + static_cast<size_t>(ev->ask_count);
        const size_t rec_sz = sizeof(L2Event) + n_lvls * sizeof(Lvl);
        if (off + rec_sz > fsize) break;
                                                                                                                                               const auto* lvls = reinterpret_cast<const Lvl*>(base + off + sizeof(L2Event));
        int64_t bp = 0, bq = 0, ap = 0, aq = 0, rbp = 0, rap = 0;                                                                              uint8_t bps = 0, aps = 0;
        if (ev->bid_count > 0) {                                                                                                                   const Lvl& b0 = *(lvls + 0);
            rbp = b0.price; bps = b0.p_s;                                                                                                          bp = to_fixed_1e8(b0.price, b0.p_s);
            bq = to_fixed_1e8(b0.qty, b0.q_s);                                                                                                 }
        if (ev->ask_count > 0) {                                                                                                                   const Lvl& a0 = *(lvls + ev->bid_count);
            rap = a0.price; aps = a0.p_s;                                                                                                          ap = to_fixed_1e8(a0.price, a0.p_s);
            aq = to_fixed_1e8(a0.qty, a0.q_s);                                                                                                 }
                                                                                                                                               PARQUET_THROW_NOT_OK(b_magic.Append(ev->magic));
        PARQUET_THROW_NOT_OK(b_sym.Append(ev->symbol_id));                                                                                     PARQUET_THROW_NOT_OK(b_mono.Append(ev->recv_mono_ns));
        PARQUET_THROW_NOT_OK(b_wall.Append(ev->recv_wall_ns));                                                                                 PARQUET_THROW_NOT_OK(b_ex_ms.Append(ev->exchange_event_ms));
        PARQUET_THROW_NOT_OK(b_tr_ms.Append(ev->exchange_trans_ms));                                                                           PARQUET_THROW_NOT_OK(b_uf.Append(ev->first_update));
        PARQUET_THROW_NOT_OK(b_ul.Append(ev->final_update));                                                                                   PARQUET_THROW_NOT_OK(b_pu.Append(ev->prev_update));
        PARQUET_THROW_NOT_OK(b_snap.Append(ev->snapshot_last_u));                                                                              PARQUET_THROW_NOT_OK(b_bc.Append(ev->bid_count));
        PARQUET_THROW_NOT_OK(b_ac.Append(ev->ask_count));                                                                                      PARQUET_THROW_NOT_OK(b_bid_1e8.Append(bp));                                                                                            PARQUET_THROW_NOT_OK(b_bid_q_1e8.Append(bq));                                                                                          PARQUET_THROW_NOT_OK(b_ask_1e8.Append(ap));                                                                                            PARQUET_THROW_NOT_OK(b_ask_q_1e8.Append(aq));                                                                                          PARQUET_THROW_NOT_OK(b_raw_bid.Append(rbp));                                                                                           PARQUET_THROW_NOT_OK(b_bid_ps.Append(bps));
        PARQUET_THROW_NOT_OK(b_raw_ask.Append(rap));                                                                                           PARQUET_THROW_NOT_OK(b_ask_ps.Append(aps));
        PARQUET_THROW_NOT_OK(b_crc.Append(ev->crc32c));                                                                                
        off += rec_sz;                                                                                                                         ++rows;
    }                                                                                                                                      ::munmap(const_cast<uint8_t*>(base), fsize);
    if (off != fsize) return -4;                                                                                                       
    std::shared_ptr<arrow::Array> a1,a2,a3,a4,a5,a6,a7,a8,a9,a10,a11,a12,a13,a14,a15,a16,a17,a18,a19,a20,a21;                              PARQUET_THROW_NOT_OK(b_magic.Finish(&a1)); PARQUET_THROW_NOT_OK(b_sym.Finish(&a2));
    PARQUET_THROW_NOT_OK(b_mono.Finish(&a3));  PARQUET_THROW_NOT_OK(b_wall.Finish(&a4));                                                   PARQUET_THROW_NOT_OK(b_ex_ms.Finish(&a5)); PARQUET_THROW_NOT_OK(b_tr_ms.Finish(&a6));
    PARQUET_THROW_NOT_OK(b_uf.Finish(&a7));    PARQUET_THROW_NOT_OK(b_ul.Finish(&a8));                                                     PARQUET_THROW_NOT_OK(b_pu.Finish(&a9));    PARQUET_THROW_NOT_OK(b_snap.Finish(&a10));
    PARQUET_THROW_NOT_OK(b_bc.Finish(&a11));   PARQUET_THROW_NOT_OK(b_ac.Finish(&a12));                                                    PARQUET_THROW_NOT_OK(b_bid_1e8.Finish(&a13)); PARQUET_THROW_NOT_OK(b_bid_q_1e8.Finish(&a14));
    PARQUET_THROW_NOT_OK(b_ask_1e8.Finish(&a15)); PARQUET_THROW_NOT_OK(b_ask_q_1e8.Finish(&a16));                                          PARQUET_THROW_NOT_OK(b_raw_bid.Finish(&a17)); PARQUET_THROW_NOT_OK(b_bid_ps.Finish(&a18));
    PARQUET_THROW_NOT_OK(b_raw_ask.Finish(&a19)); PARQUET_THROW_NOT_OK(b_ask_ps.Finish(&a20));                                             PARQUET_THROW_NOT_OK(b_crc.Finish(&a21));
                                                                                                                                           auto schema = arrow::schema({
        arrow::field("magic", arrow::uint32()), arrow::field("symbol_id", arrow::uint32()),                                                    arrow::field("recv_mono_ns", arrow::uint64()), arrow::field("recv_wall_ns", arrow::uint64()),
        arrow::field("exchange_event_ms", arrow::uint64()), arrow::field("exchange_trans_ms", arrow::uint64()),                                arrow::field("first_update", arrow::uint64()), arrow::field("final_update", arrow::uint64()),
        arrow::field("prev_update", arrow::uint64()), arrow::field("snapshot_last_u", arrow::uint64()),                                        arrow::field("bid_count", arrow::uint16()), arrow::field("ask_count", arrow::uint16()),
        arrow::field("top_bid_price_1e8", arrow::int64()), arrow::field("top_bid_qty_1e8", arrow::int64()),                                    arrow::field("top_ask_price_1e8", arrow::int64()), arrow::field("top_ask_qty_1e8", arrow::int64()),
        arrow::field("raw_top_bid_int64", arrow::int64()), arrow::field("top_bid_scale", arrow::uint8()),                                      arrow::field("raw_top_ask_int64", arrow::int64()), arrow::field("top_ask_scale", arrow::uint8()),
        arrow::field("crc32c", arrow::uint32())                                                                                            });
                                                                                                                                           auto table = arrow::Table::Make(schema, {a1,a2,a3,a4,a5,a6,a7,a8,a9,a10,a11,a12,a13,a14,a15,a16,a17,a18,a19,a20,a21});                 parquet::WriterProperties::Builder pb;                                                                                                 pb.compression(parquet::Compression::ZSTD);
    pb.compression_level(6);                                                                                                               std::shared_ptr<arrow::io::FileOutputStream> out;
    PARQUET_ASSIGN_OR_THROW(out, arrow::io::FileOutputStream::Open(out_pq));                                                               PARQUET_THROW_NOT_OK(parquet::arrow::WriteTable(*table, arrow::default_memory_pool(), out, 500000, pb.build()));
    std::println("[BIN -> ZSTD-6 PARQUET] {} (rows={}, exact_bytes={})", out_pq, rows, off);                                               return 0;
}                                                                                                                                      
int export_csv_stdin(const std::string& out_pq) {                                                                                          arrow::Int64Builder b_id, b_price_1e8, b_qty_1e8, b_quote_1e8, b_ts_ms;
    arrow::BooleanBuilder b_buyer_maker, b_best_match;                                                                                 
    std::array<char, 512> line{};                                                                                                          size_t rows = 0;
    while (std::fgets(line.data(), static_cast<int>(line.size()), stdin)) {                                                                    std::string_view sv(line.data());
        while (!sv.empty() && (sv.back() == '\n' || sv.back() == '\r')) sv.remove_suffix(1);                                                   if (sv.empty() || sv.starts_with("id,")) continue;
                                                                                                                                               std::array<std::string_view, 7> cols{};
        size_t c = 0, p = 0;                                                                                                                   while (c < 7 && p <= sv.size()) {
            size_t nx = sv.find(',', p);                                                                                                           if (nx == std::string_view::npos) { cols.at(c++) = sv.substr(p); break; }
            cols.at(c++) = sv.substr(p, nx - p);                                                                                                   p = nx + 1;
        }                                                                                                                                      if (c < 6) continue;
        int64_t tid = 0, ts = 0;                                                                                                               std::from_chars(cols.at(0).data(), cols.at(0).data() + cols.at(0).size(), tid);
        std::from_chars(cols.at(4).data(), cols.at(4).data() + cols.at(4).size(), ts);                                                         const bool is_bm = (!cols.at(5).empty() && (cols.at(5).front() == 'T' || cols.at(5).front() == 't' || cols.at(5).front() == '1'));                                                                                                                                            const bool is_best = (c >= 7 && !cols.at(6).empty() && (cols.at(6).front() == 'T' || cols.at(6).front() == 't' || cols.at(6).front() == '1'));                                                                                                                        
        PARQUET_THROW_NOT_OK(b_id.Append(tid));                                                                                                PARQUET_THROW_NOT_OK(b_price_1e8.Append(parse_decimal_1e8(cols.at(1))));
        PARQUET_THROW_NOT_OK(b_qty_1e8.Append(parse_decimal_1e8(cols.at(2))));                                                                 PARQUET_THROW_NOT_OK(b_quote_1e8.Append(parse_decimal_1e8(cols.at(3))));
        PARQUET_THROW_NOT_OK(b_ts_ms.Append(ts));                                                                                              PARQUET_THROW_NOT_OK(b_buyer_maker.Append(is_bm));
        PARQUET_THROW_NOT_OK(b_best_match.Append(is_best));                                                                                    ++rows;
    }                                                                                                                                  
    std::shared_ptr<arrow::Array> a1,a2,a3,a4,a5,a6,a7;                                                                                
PARQUET_THROW_NOT_OK(b_id.Finish(&a1)); PARQUET_THROW_NOT_OK(b_price_1e8.Finish(&a2));                                                 PARQUET_THROW_NOT_OK(b_qty_1e8.Finish(&a3)); PARQUET_THROW_NOT_OK(b_quote_1e8.Finish(&a4));
PARQUET_THROW_NOT_OK(b_ts_ms.Finish(&a5)); PARQUET_THROW_NOT_OK(b_buyer_maker.Finish(&a6));                                            PARQUET_THROW_NOT_OK(b_best_match.Finish(&a7));
auto schema = arrow::schema({                                                                                                          arrow::field("trade_id", arrow::int64()),
arrow::field("price_1e8", arrow::int64()),                                                                                             arrow::field("qty_1e8", arrow::int64()),
arrow::field("quote_qty_1e8", arrow::int64()),                                                                                         arrow::field("exchange_ts_ms", arrow::int64()),
arrow::field("is_buyer_maker", arrow::boolean()),                                                                                      arrow::field("is_best_match", arrow::boolean())
});                                                                                                                                    auto table = arrow::Table::Make(schema, {a1,a2,a3,a4,a5,a6,a7});
parquet::WriterProperties::Builder pb;                                                                                                 pb.compression(parquet::Compression::ZSTD);
pb.compression_level(6);                                                                                                               std::shared_ptr<arrow::io::FileOutputStream> out;
PARQUET_ASSIGN_OR_THROW(out, arrow::io::FileOutputStream::Open(out_pq));                                                               PARQUET_THROW_NOT_OK(parquet::arrow::WriteTable(*table, arrow::default_memory_pool(), out, 500000, pb.build()));
std::println("[HIST ZIP -> ZSTD-6 PARQUET] {} (trades={})", out_pq, rows);                                                             return 0;
}                                                                                                                                      int main(int argc, char** argv) {
if (argc < 3) return 1;                                                                                                                std::string mode = argv[1];
if (mode == "--bin" && argc >= 4) return export_bin(argv[2], argv[3]);                                                                 if (mode == "--csv" && argc >= 3) return export_csv_stdin(argv[2]);
return 2;
}
