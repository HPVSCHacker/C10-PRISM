#pragma once

#include <mutex>
#include <string>

class LineConnection {
public:
    explicit LineConnection(int fd);

    // Sends a complete newline-terminated message safely across threads.
    // Set useMutex = false only for the concurrent-write race demo.
    bool sendLine(const std::string& msg, bool useMutex = true);

    // Reads until a full '\n'-terminated line is assembled.
    // Preserves leftover bytes in buffer_ for the next call.
    bool readLine(std::string& outLine);

    int fd() const;

private:
    int fd_;
    std::string buffer_;
    std::mutex writeMutex_;
};