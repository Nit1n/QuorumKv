#include "quorumkv/logging.h"

#include <cstdio>
#include <cstdlib>
#include <iostream>
#include <stdexcept>
#include <string>
#include <unistd.h>

namespace {

void require(bool condition, const char* message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

/* Verifies the JSON Lines schema, UTC timestamp, and escaping of special bytes. */
void test_json_line_schema_and_escaping() {
    FILE* capture = std::tmpfile();
    require(capture != nullptr, "Could not create log capture file");
    const int original_stderr = dup(STDERR_FILENO);
    require(original_stderr != -1, "Could not duplicate stderr");
    require(dup2(fileno(capture), STDERR_FILENO) != -1,
            "Could not redirect stderr");

    quorumkv::log(quorumkv::LogLevel::Warning, "test\"component", "escaped_event",
                  std::string("line one\nline \"two\" invalid ") +
                      static_cast<char>(0xff));
    std::fflush(stderr);
    std::fflush(capture);
    require(dup2(original_stderr, STDERR_FILENO) != -1,
            "Could not restore stderr");
    close(original_stderr);

    require(std::fseek(capture, 0, SEEK_SET) == 0,
            "Could not rewind log capture file");
    std::string record;
    for (int character = std::fgetc(capture); character != EOF;
         character = std::fgetc(capture)) {
        record += static_cast<char>(character);
    }
    std::fclose(capture);

    require(record.find("{\"timestamp\":\"") == 0,
            "Log record did not start with the timestamp field");
    require(record.size() > 39 && record[18] == '-' && record[37] == 'Z' &&
                record[38] == '"',
            "Timestamp was not formatted as UTC ISO-8601");
    require(record.find("\"level\":\"warning\"") != std::string::npos,
            "Log level was not serialized");
    require(record.find("\"component\":\"test\\\"component\"") !=
                std::string::npos,
            "Component was not JSON-escaped");
    require(record.find("\"event\":\"escaped_event\"") != std::string::npos,
            "Event was not serialized");
    require(record.find("\"message\":\"line one\\nline \\\"two\\\" invalid " \
                        "\\u00ff\"") != std::string::npos &&
                record.find("invalid \\u00ff") != std::string::npos,
            "Message was not JSON-escaped");
    require(record.ends_with("\"}\n"), "Log record was not a single JSON line");
    std::size_t separator_count = 0;
    for (const char character : record) {
        separator_count += character == ',' ? 1U : 0U;
    }
    require(separator_count == 4,
            "Log record did not contain exactly the five standard fields");
}

}  // namespace

int main() {
    try {
        test_json_line_schema_and_escaping();
        quorumkv::log(quorumkv::LogLevel::Info, "logging_test", "passed",
                      "Structured logging tests passed");
        return EXIT_SUCCESS;
    } catch (const std::exception& error) {
        quorumkv::log(quorumkv::LogLevel::Error, "logging_test", "failed",
                      "Structured logging test failed: ", error.what());
        return EXIT_FAILURE;
    }
}
