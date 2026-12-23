#include "networking.hpp"

#include <sys/socket.h>
#include <unistd.h>

LineConnection::LineConnection(int fd) : fd_(fd) {}

bool LineConnection::sendLine(const std::string& msg, bool useMutex) {
    std::string payload = msg + "\n";

    auto doSend = [&]() -> bool {
        size_t totalSent = 0;
        while (totalSent < payload.size()) {
            ssize_t n = send(fd_, payload.data() + totalSent,
                             payload.size() - totalSent, MSG_NOSIGNAL);
            if (n <= 0) {
                return false;
            }
            totalSent += static_cast<size_t>(n);
        }
        return true;
    };

    if (useMutex) {
        std::lock_guard<std::mutex> lock(writeMutex_);
        return doSend();
    }
    return doSend();
}

bool LineConnection::readLine(std::string& outLine) {
    while (true) {
        size_t nl = buffer_.find('\n');
        if (nl != std::string::npos) {
            outLine = buffer_.substr(0, nl);
            if (!outLine.empty() && outLine.back() == '\r') {
                outLine.pop_back();
            }
            buffer_.erase(0, nl + 1);
            return true;
        }

        char temp[512];
        ssize_t n = recv(fd_, temp, sizeof(temp), 0);
        if (n <= 0) {
            return false;
        }
        buffer_.append(temp, static_cast<size_t>(n));
    }
}

int LineConnection::fd() const {
    return fd_;
}