#pragma once

#include <cerrno>
#include <sstream>
#include <string>
#include <string_view>
#include <utility>

namespace quorumkv {

enum class LogLevel {
    Debug,
    Info,
    Warning,
    Error,
};

void write_log(LogLevel level, std::string_view component,
               std::string_view event, std::string_view message);
void log_system_error(LogLevel level, std::string_view component,
                      std::string_view event, std::string_view operation,
                      int error_number = errno);

template <typename... Parts>
void log(LogLevel level, std::string_view component, std::string_view event,
         Parts&&... parts) {
    std::ostringstream message;
    (message << ... << std::forward<Parts>(parts));
    write_log(level, component, event, message.str());
}

}  // namespace quorumkv
