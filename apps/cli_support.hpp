// Small argument parser shared by the command line tools.
// Copyright 2026 Summon Software Labs. Apache License 2.0.
#ifndef TOS_APPS_CLI_SUPPORT_HPP
#define TOS_APPS_CLI_SUPPORT_HPP

#include <algorithm>
#include <charconv>
#include <cstdint>
#include <cstdlib>
#include <initializer_list>
#include <iostream>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace tos_cli {

struct Arguments {
  std::vector<std::string> positional;
  std::vector<std::pair<std::string, std::string>> options;

  [[nodiscard]] bool has(std::string_view name) const {
    for (const auto& option : options) {
      if (option.first == name) return true;
    }
    return false;
  }
  [[nodiscard]] std::string get(std::string_view name, std::string fallback = {}) const {
    for (const auto& option : options) {
      if (option.first == name) return option.second;
    }
    return fallback;
  }
  /// A decimal or 0x-prefixed number. Anything else ends the program as a usage error:
  /// a number read only in part, or wrapped, would silently mean another value.
  [[nodiscard]] std::uint64_t get_u64(std::string_view name, std::uint64_t fallback = 0,
                                      std::uint64_t maximum = UINT64_MAX) const {
    if (!has(name)) return fallback;
    const std::string text = get(name);
    std::string_view digits = text;
    int base = 10;
    if (digits.size() > 2 && digits[0] == '0' && (digits[1] == 'x' || digits[1] == 'X')) {
      base = 16;
      digits.remove_prefix(2);
    }
    std::uint64_t value = 0;
    const char* end = digits.data() + digits.size();
    const auto parsed = std::from_chars(digits.data(), end, value, base);
    if (digits.empty() || parsed.ec != std::errc{} || parsed.ptr != end || value > maximum) {
      std::cerr << "--" << name << " needs a number up to " << maximum << ", got '" << text << "'"
                << std::endl;
      std::exit(2);
    }
    return value;
  }
  [[nodiscard]] std::uint16_t get_u16(std::string_view name, std::uint16_t fallback = 0) const {
    return static_cast<std::uint16_t>(get_u64(name, fallback, UINT16_MAX));
  }
  [[nodiscard]] std::uint32_t get_u32(std::string_view name, std::uint32_t fallback = 0) const {
    return static_cast<std::uint32_t>(get_u64(name, fallback, UINT32_MAX));
  }

  /// A misspelled option must not be ignored: without "--persist", for example, nothing
  /// would be saved. Prints the first unknown one and returns false.
  [[nodiscard]] bool only_known(std::initializer_list<std::string_view> known) const {
    for (const auto& option : options) {
      if (std::find(known.begin(), known.end(), option.first) == known.end()) {
        std::cerr << "unknown option --" << option.first << std::endl;
        return false;
      }
    }
    return true;
  }
};

[[nodiscard]] inline Arguments parse(int argc, char** argv, int start_index = 1) {
  Arguments arguments;
  for (int i = start_index; i < argc; ++i) {
    const std::string token = argv[i];
    if (token.rfind("--", 0) == 0) {
      const std::size_t equals = token.find('=');
      if (equals != std::string::npos) {
        arguments.options.emplace_back(token.substr(2, equals - 2), token.substr(equals + 1));
        continue;
      }
      const std::string name = token.substr(2);
      if (i + 1 < argc && std::string(argv[i + 1]).rfind("--", 0) != 0) {
        arguments.options.emplace_back(name, argv[i + 1]);
        ++i;
      } else {
        arguments.options.emplace_back(name, std::string());
      }
      continue;
    }
    arguments.positional.push_back(token);
  }
  return arguments;
}

inline void print_usage(std::string_view program, std::string_view body) {
  std::cout << program << " - Transport Offload Scheduler\n\n" << body << std::endl;
}

}  // namespace tos_cli

#endif  // TOS_APPS_CLI_SUPPORT_HPP
