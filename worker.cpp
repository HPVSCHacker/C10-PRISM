#include "networking.hpp"

#include <arpa/inet.h>
#include <atomic>
#include <chrono>
#include <csignal>
#include <iostream>
#include <netinet/in.h>
#include <string>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <vector>

std::atomic<bool> g_running{true};

void handleSignal(int) {
    g_running = false;
    std::_Exit(0);
}

int connectToCoordinator(const std::string& host, int port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(static_cast<uint16_t>(port));
    inet_pton(AF_INET, host.c_str(), &addr.sin_addr);

    if (connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        close(fd);
        return -1;
    }
    return fd;
}

void runRaceDemo(LineConnection& conn, const std::string& id, bool useMutex) {
    std::cout << "[Worker " << id << "] Running concurrent write test ("
              << (useMutex ? "SYNCHRONIZED with mutex" : "UNSYNCHRONIZED race")
              << ")...\n";

    std::vector<std::thread> threads;
    for (int t = 0; t < 4; ++t) {
        threads.emplace_back([&, t]() {
            for (int i = 0; i < 15; ++i) {
                std::string payload = "DEMO thread=" + std::to_string(t) +
                                      " seq=" + std::to_string(i) + " " +
                                      std::string(80, static_cast<char>('A' + t));
                conn.sendLine(payload, useMutex);
            }
        });
    }
    for (auto& th : threads) th.join();
}

int main(int argc, char* argv[]) {
    std::signal(SIGINT, handleSignal);
    std::signal(SIGTERM, handleSignal);

    if (argc < 2) {
        std::cerr << "Usage: " << argv[0]
                  << " <worker_id> [port=5000] [--race | --safe]\n";
        return 1;
    }

    std::string id = argv[1];
    int port = 5000;
    bool raceMode = false;
    bool safeMode = false;

    for (int i = 2; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--race") raceMode = true;
        else if (arg == "--safe") safeMode = true;
        else port = std::stoi(arg);
    }

    int fd = connectToCoordinator("127.0.0.1", port);
    if (fd < 0) {
        perror("connect");
        return 1;
    }

    LineConnection conn(fd);
    if (!conn.sendLine("REGISTER " + id)) {
        std::cerr << "Failed to send REGISTER\n";
        close(fd);
        return 1;
    }

    if (raceMode || safeMode) {
        runRaceDemo(conn, id, safeMode);
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        close(fd);
        return 0;
    }

    std::cout << "[Worker " << id << "] Registered on 127.0.0.1:" << port
              << ". Sending HEARTBEAT every 500 ms...\n"
              << std::flush;

    std::thread reader([&]() {
        std::string reply;
        while (g_running && conn.readLine(reply)) {
            if (reply == "ERROR REGISTER_FIRST") {
                std::cerr << "[Worker " << id << "] Coordinator error: " << reply << "\n";
            }
        }
    });

    while (g_running) {
        if (!conn.sendLine("HEARTBEAT")) {
            std::cerr << "[Worker " << id << "] Lost connection to coordinator.\n";
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(500));
    }

    g_running = false;
    shutdown(fd, SHUT_RDWR);
    close(fd);
    if (reader.joinable()) reader.join();
    return 0;
}