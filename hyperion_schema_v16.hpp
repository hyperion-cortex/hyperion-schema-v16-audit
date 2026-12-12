#pragma once
#include <cstdint>
#include <cstddef>

namespace hyperion::v16 {

#pragma pack(push, 1)
struct Lvl {
    int64_t price;
    int64_t qty;
    uint8_t p_s;
    uint8_t q_s;
};

struct L2Event {
    uint64_t recv_mono_ns;
    uint64_t recv_wall_ns;
    uint64_t exchange_event_ms;
    uint64_t exchange_trans_ms;
    uint64_t first_update;
    uint64_t final_update;
    uint64_t prev_update;
    uint64_t snapshot_last_u;
    uint32_t symbol_id;
    uint16_t bid_count;
    uint16_t ask_count;
    uint32_t magic;
    uint32_t crc32c;
};
#pragma pack(pop)

static_assert(sizeof(Lvl) == 18, "Lvl must be 18 bytes");
static_assert(sizeof(L2Event) == 80, "L2Event must be 80 bytes");

} // namespace hyperion::v16
