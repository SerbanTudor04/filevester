#pragma once
#include <cstdint>
#include <vector>

namespace filevester {

    // LZ77 compression with a 4KB sliding window
    constexpr int LZ77_WINDOW  = 4096;
    constexpr int LZ77_LOOKAHEAD = 258;

    std::vector<uint8_t> compress(const uint8_t* data, size_t size);
    std::vector<uint8_t> decompress(const uint8_t* data, size_t size);

} // namespace filevester