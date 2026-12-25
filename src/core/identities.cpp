// Copyright 2026 Summon Software Labs. Apache License 2.0.
#include "tos/core/identities.hpp"

#include <charconv>
#include <cstdio>

namespace tos {
namespace {

std::string format_unsigned(std::uint64_t value) {
  char buffer[32] = {0};
  std::snprintf(buffer, sizeof(buffer), "0x%016llx", static_cast<unsigned long long>(value));
  return std::string(buffer);
}

}  // namespace

std::string format_id(std::uint64_t value) { return format_unsigned(value); }

std::string format_generation(std::uint64_t value) { return format_unsigned(value); }

bool parse_id(std::string_view text, std::uint64_t& out) noexcept {
  if (text.empty() || text.size() > 20) return false;
  int base = 10;
  if (text.size() > 2 && text[0] == '0' && (text[1] == 'x' || text[1] == 'X')) {
    base = 16;
    text.remove_prefix(2);
  } else if (text.size() > 1 && text[0] == '0') {
    base = 8;
  }
  // The whole text must be a number that fits: a sign, a blank or an overflow is not an
  // identity, and naming another one by accident would act on the wrong object.
  std::uint64_t value = 0;
  const char* end = text.data() + text.size();
  const auto parsed = std::from_chars(text.data(), end, value, base);
  if (parsed.ec != std::errc{} || parsed.ptr != end) return false;
  out = value;
  return true;
}

}  // namespace tos
