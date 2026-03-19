#pragma once
#include <cstdint>
#include <vector>

namespace filevester {

    constexpr int LZ77_WINDOW    = 32768;
    constexpr int LZ77_LOOKAHEAD = 258;

    // Compress/decompress a single independent chunk.
    // Each chunk carries its own 8-byte size header.
    std::vector<uint8_t> compress  (const uint8_t* data, size_t size);
    std::vector<uint8_t> decompress(const uint8_t* data, size_t size);

} // namespace filevester