#include "networking.hpp"

#include <arpa/inet.h>
#include <atomic>
#include <chrono>
#include <csignal>
#include <iomanip>
#include <iostream>
#include <memory>
#include <mutex>
#include <netinet/in.h>
#include <sstream>
#include <string>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <unordered_map>

using Clock = std::chrono::steady_clock;

constexpr int kHeartbeatIntervalMs = 500;
constexpr int kMissedLimit = 3;
constexpr auto kTimeout = std::chrono::milliseconds(kHeartbeatIntervalMs * kMissedLimit); // 1500 ms
constexpr int kWatchdogPollMs = 50;

struct WorkerState {
    std::string id;
    Clock::time_point lastHeartbeat;
    bool available = true;
    int heartbeatsReceived = 0;
    std::shared_ptr<LineConnection> conn;
};

std::mutex g_workersMutex;
std::unordered_map<std::string, WorkerState> g_workers;
std::atomic<bool> g_running{true};

void handleSignal(int) {
    g_running = false;
}

std::string timestamp() {
    auto now = std::chrono::system_clock::now();
    auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                  now.time_since_epoch()) % 1000;
    std::time_t t = std::chrono::system_clock::to_time_t(now);
    std::tm tmBuf{};
    localtime_r(&t, &tmBuf);
    std::ostringstream oss;
    oss << std::put_time(&tmBuf, "%H:%M:%S")
        << '.' << std::setfill('0') << std::setw(3) << ms.count();
    return oss.str();
}

void watchdogLoop() {
    while (g_running) {
        std::this_thread::sleep_for(std::chrono::milliseconds(kWatchdogPollMs));
        auto now = Clock::now();

        std::lock_guard<std::mutex> lock(g_workersMutex);
        for (auto& [id, w] : g_workers) {
            if (!w.available) continue;

            auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                                 now - w.lastHeartbeat)
                                 .count();
            if (elapsedMs >= kTimeout.count()) {
                w.available = false;
                std::cout << "[" << timestamp() << "] [ALERT] Worker " << id
                          << " marked UNAVAILABLE (elapsed since last heartbeat: "
                          << elapsedMs << " ms)\n"
                          << std::flush;
            }
        }
    }
}

void handleClient(int clientFd) {
    auto conn = std::make_shared<LineConnection>(clientFd);
    std::string workerId;
    std::string line;

    while (g_running && conn->readLine(line)) {
        if (line.rfind("REGISTER ", 0) == 0) {
            workerId = line.substr(9);
            auto now = Clock::now();
            {
                std::lock_guard<std::mutex> lock(g_workersMutex);
                g_workers[workerId] = WorkerState{workerId, now, true, 0, conn};
            }
            std::cout << "[" << timestamp() << "] [REGISTER] Worker " << workerId
                      << " connected.\n"
                      << std::flush;
            conn->sendLine("REGISTERED " + workerId);
        } else if (line == "HEARTBEAT" || line.rfind("HEARTBEAT ", 0) == 0) {
            if (workerId.empty()) {
                conn->sendLine("ERROR REGISTER_FIRST");
                continue;
            }
            auto now = Clock::now();
            bool recovered = false;
            int count = 0;
            {
                std::lock_guard<std::mutex> lock(g_workersMutex);
                auto it = g_workers.find(workerId);
                if (it != g_workers.end()) {
                    recovered = !it->second.available;
                    it->second.available = true;
                    it->second.lastHeartbeat = now;
                    count = ++it->second.heartbeatsReceived;
                }
            }
            if (recovered) {
                std::cout << "[" << timestamp() << "] [RECOVER] Worker " << workerId
                          << " is AVAILABLE again.\n"
                          << std::flush;
            }
            if (count % 4 == 1) {
                std::cout << "[" << timestamp() << "] [HEARTBEAT] Worker " << workerId
                          << " (count=" << count << ")\n"
                          << std::flush;
            }
            conn->sendLine("ACK " + std::to_string(count));
        } else {
            std::cout << "[" << timestamp() << "] [MSG] From "
                      << (workerId.empty() ? "unknown" : workerId)
                      << ": " << line << "\n"
                      << std::flush;
        }
    }

    if (!workerId.empty()) {
        std::cout << "[" << timestamp() << "] [DISCONNECT] Worker " << workerId
                  << " closed socket (watchdog will mark UNAVAILABLE if no reconnect).\n"
                  << std::flush;
    }
    close(clientFd);
}

int main(int argc, char* argv[]) {
    std::signal(SIGINT, handleSignal);
    std::signal(SIGTERM, handleSignal);

    int port = (argc >= 2) ? std::stoi(argv[1]) : 5000;

    int serverFd = socket(AF_INET, SOCK_STREAM, 0);
    if (serverFd < 0) {
        perror("socket");
        return 1;
    }

    int opt = 1;
    setsockopt(serverFd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(static_cast<uint16_t>(port));
    inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);

    if (bind(serverFd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        perror("bind");
        close(serverFd);
        return 1;
    }

    if (listen(serverFd, 16) < 0) {
        perror("listen");
        close(serverFd);
        return 1;
    }

    std::cout << "[" << timestamp() << "] Coordinator listening on 127.0.0.1:"
              << port << " (interval=" << kHeartbeatIntervalMs
              << "ms, missedLimit=" << kMissedLimit
              << ", timeout=" << kTimeout.count() << "ms)\n"
              << std::flush;

    std::thread watchdog(watchdogLoop);

    while (g_running) {
        sockaddr_in clientAddr{};
        socklen_t clientLen = sizeof(clientAddr);
        int clientFd = accept(serverFd, reinterpret_cast<sockaddr*>(&clientAddr), &clientLen);
        if (clientFd < 0) {
            if (!g_running) break;
            continue;
        }
        std::thread(handleClient, clientFd).detach();
    }

    close(serverFd);
    if (watchdog.joinable()) watchdog.join();
    return 0;
}