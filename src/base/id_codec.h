#pragma once

#include <butil/big_endian.h>
#include <pain/status.h>
#include <array>
#include <charconv>
#include <cstdint>
#include <string>
#include <string_view>
#include <boost/assert.hpp>

namespace pain::id_codec {

constexpr unsigned kHexRadix = 16;
constexpr unsigned kNibbleBits = 4;

template <typename T>
T read(std::string_view bytes, size_t offset) {
    T value{};
    butil::ReadBigEndian(bytes.data() + offset, &value);
    return value;
}

inline std::string hex_encode(std::string_view bytes) {
    constexpr std::string_view kDigits = "0123456789abcdef";
    std::string output;
    output.reserve(bytes.size() * 2);
    for (unsigned char c : bytes) {
        output += kDigits[c >> kNibbleBits];
        output += kDigits[c & (kHexRadix - 1)];
    }
    return output;
}

template <typename ID>
Status hex_decode(std::string_view text, ID* id) {
    if (text.size() != 2 * ID::kSize) {
        return Status(PAIN_ERR_INVALID_ARGUMENT, "Invalid hex ID length");
    }
    std::array<char, ID::kSize> bytes;
    for (char& c : bytes) {
        uint8_t value = 0;
        const auto* end = text.data() + 2;
        auto [ptr, ec] = std::from_chars(text.data(), end, value, kHexRadix);
        if (ec != std::errc() || ptr != end) {
            return Status(PAIN_ERR_INVALID_ARGUMENT, "Invalid hex ID");
        }
        c = static_cast<char>(value);
        text.remove_prefix(2);
    }
    return ID::parse({bytes.data(), bytes.size()}, id);
}

template <typename ID>
ID from_str_or_die(std::string_view text) {
    ID id;
    const auto status = ID::from_str(text, &id);
    BOOST_ASSERT_MSG(status.ok(), status.error_cstr());
    return id;
}

} // namespace pain::id_codec
