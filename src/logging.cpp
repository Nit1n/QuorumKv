#include "quorumkv/logging.h"

#include <chrono>
#include <cstdio>
#include <ctime>
#include <iomanip>
#include <mutex>
#include <sstream>
#include <system_error>
#include <cstdint>

namespace quorumkv {
namespace {

std::mutex log_mutex;

const char* level_name(LogLevel level) {
    switch (level) {
        case LogLevel::Debug:
            return "debug";
        case LogLevel::Info:
            return "info";
        case LogLevel::Warning:
            return "warning";
        case LogLevel::Error:
            return "error";
    }
    return "error";
}

std::string json_escape(std::string_view value) {
    std::string escaped;
    escaped.reserve(value.size());
    for (std::size_t index = 0; index < value.size();) {
        const auto character = static_cast<unsigned char>(value[index]);
        if (character >= 0x80) {
            std::size_t sequence_size = 0;
            std::uint32_t code_point = 0;
            std::uint32_t minimum_code_point = 0;
            if (character >= 0xc2 && character <= 0xdf) {
                sequence_size = 2;
                code_point = character & 0x1f;
                minimum_code_point = 0x80;
            } else if (character >= 0xe0 && character <= 0xef) {
                sequence_size = 3;
                code_point = character & 0x0f;
                minimum_code_point = 0x800;
            } else if (character >= 0xf0 && character <= 0xf4) {
                sequence_size = 4;
                code_point = character & 0x07;
                minimum_code_point = 0x10000;
            }

            bool valid_sequence = sequence_size != 0 &&
                                  index + sequence_size <= value.size();
            for (std::size_t offset = 1;
                 valid_sequence && offset < sequence_size; ++offset) {
                const auto continuation =
                    static_cast<unsigned char>(value[index + offset]);
                if ((continuation & 0xc0) != 0x80) {
                    valid_sequence = false;
                } else {
                    code_point = (code_point << 6) | (continuation & 0x3f);
                }
            }
            valid_sequence =
                valid_sequence && code_point >= minimum_code_point &&
                code_point <= 0x10ffff &&
                !(code_point >= 0xd800 && code_point <= 0xdfff);
            if (valid_sequence) {
                escaped.append(value.substr(index, sequence_size));
                index += sequence_size;
            } else {
                constexpr char hex[] = "0123456789abcdef";
                escaped += "\\u00";
                escaped += hex[character >> 4];
                escaped += hex[character & 0x0f];
                ++index;
            }
            continue;
        }

        switch (character) {
            case '"':
                escaped += "\\\"";
                break;
            case '\\':
                escaped += "\\\\";
                break;
            case '\b':
                escaped += "\\b";
                break;
            case '\f':
                escaped += "\\f";
                break;
            case '\n':
                escaped += "\\n";
                break;
            case '\r':
                escaped += "\\r";
                break;
            case '\t':
                escaped += "\\t";
                break;
            default:
                if (character < 0x20) {
                    constexpr char hex[] = "0123456789abcdef";
                    escaped += "\\u00";
                    escaped += hex[character >> 4];
                    escaped += hex[character & 0x0f];
                } else {
                    escaped += static_cast<char>(character);
                }
        }
        ++index;
    }
    return escaped;
}

std::string timestamp_now() {
    using namespace std::chrono;
    const auto now = system_clock::now();
    const auto milliseconds_part =
        duration_cast<milliseconds>(now.time_since_epoch()) % 1000;
    const std::time_t seconds_part = system_clock::to_time_t(now);
    std::tm utc_time{};
    gmtime_r(&seconds_part, &utc_time);

    std::ostringstream timestamp;
    timestamp << std::put_time(&utc_time, "%Y-%m-%dT%H:%M:%S") << '.'
              << std::setw(3) << std::setfill('0') << milliseconds_part.count()
              << 'Z';
    return timestamp.str();
}

}  // namespace

void write_log(LogLevel level, std::string_view component,
               std::string_view event, std::string_view message) {
    std::ostringstream record;
    record << "{\"timestamp\":\"" << timestamp_now()
           << "\",\"level\":\"" << level_name(level)
           << "\",\"component\":\"" << json_escape(component)
           << "\",\"event\":\"" << json_escape(event)
           << "\",\"message\":\"" << json_escape(message) << "\"}\n";
    const std::string serialized = record.str();

    const std::lock_guard<std::mutex> lock(log_mutex);
    std::fwrite(serialized.data(), 1, serialized.size(), stderr);
    std::fflush(stderr);
}

void log_system_error(LogLevel level, std::string_view component,
                      std::string_view event, std::string_view operation,
                      int error_number) {
    const std::error_code error(error_number, std::generic_category());
    log(level, component, event, operation, " failed: ", error.message());
}

}  // namespace quorumkv
