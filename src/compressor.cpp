#include "filevester/compressor.h"
#include <cstring>
#include <stdexcept>

namespace filevester {

// ── Encoding ──────────────────────────────────────────────────────────────────
// Each token is one of:
//   Literal:  0-bit flag (0) + 8-bit byte
//   Back-ref: 1-bit flag (1) + 12-bit offset + 8-bit length (stored as len-3)
//
// Bits are packed MSB-first into bytes via a simple BitWriter.

struct BitWriter {
    std::vector<uint8_t>& out;
    uint8_t  buf  = 0;
    int      bits = 0; // bits accumulated in buf

    void write(uint32_t val, int n) {
        for (int i = n - 1; i >= 0; --i) {
            buf = (buf << 1) | ((val >> i) & 1);
            if (++bits == 8) { out.push_back(buf); buf = 0; bits = 0; }
        }
    }
    void flush() {
        if (bits) { out.push_back(buf << (8 - bits)); buf = 0; bits = 0; }
    }
};

struct BitReader {
    const uint8_t* data;
    size_t         size;
    size_t         byte_pos = 0;
    int            bit_pos  = 7; // next bit index within current byte

    uint32_t read(int n) {
        uint32_t val = 0;
        for (int i = 0; i < n; ++i) {
            if (byte_pos >= size) throw std::runtime_error("decompress: stream truncated");
            val = (val << 1) | ((data[byte_pos] >> bit_pos) & 1);
            if (--bit_pos < 0) { ++byte_pos; bit_pos = 7; }
        }
        return val;
    }
    bool done() const {
        return byte_pos >= size;
    }
};

std::vector<uint8_t> compress(const uint8_t* src, size_t src_size) {
    // Store original size as 8-byte little-endian header
    std::vector<uint8_t> out;
    out.reserve(src_size);
    for (int i = 0; i < 8; ++i)
        out.push_back((src_size >> (i * 8)) & 0xFF);

    BitWriter bw{out};
    size_t pos = 0;

    while (pos < src_size) {
        // Search the sliding window for the longest match
        int  best_len = 0, best_off = 0;
        int  win_start = (pos > LZ77_WINDOW) ? (int)(pos - LZ77_WINDOW) : 0;
        int  max_len   = std::min((int)(src_size - pos), LZ77_LOOKAHEAD);

        for (int w = win_start; w < (int)pos; ++w) {
            int len = 0;
            while (len < max_len && src[w + len] == src[pos + len]) ++len;
            if (len > best_len) { best_len = len; best_off = (int)pos - w; }
        }

        if (best_len >= 3) {
            // Back-reference token: flag=1, 12-bit offset, 8-bit (len-3)
            bw.write(1, 1);
            bw.write((uint32_t)best_off, 12);
            bw.write((uint32_t)(best_len - 3), 8);
            pos += best_len;
        } else {
            // Literal token: flag=0, 8-bit byte
            bw.write(0, 1);
            bw.write(src[pos], 8);
            ++pos;
        }
    }
    bw.flush();
    return out;
}

std::vector<uint8_t> decompress(const uint8_t* data, size_t size) {
    if (size < 8) throw std::runtime_error("decompress: missing header");

    uint64_t original_size = 0;
    for (int i = 0; i < 8; ++i)
        original_size |= (uint64_t)data[i] << (i * 8);

    std::vector<uint8_t> out;
    out.reserve(original_size);

    BitReader br{data + 8, size - 8};

    while (!br.done() && out.size() < original_size) {
        uint32_t flag = br.read(1);
        if (flag == 0) {
            out.push_back((uint8_t)br.read(8));
        } else {
            uint32_t offset = br.read(12);
            uint32_t length = br.read(8) + 3;
            if (offset == 0) throw std::runtime_error("decompress: zero offset");
            size_t start = out.size() - offset;
            for (uint32_t i = 0; i < length; ++i)
                out.push_back(out[start + i]);
        }
    }
    return out;
}

} // namespace filevester