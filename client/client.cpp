#define WIN32_LEAN_AND_MEAN
#include <winsock2.h>
#include <ws2tcpip.h>
#include <windows.h>

#include <atomic>
#include <cctype>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#pragma comment(lib, "Ws2_32.lib")

constexpr size_t MAX_REQ_FRAME = 512;   // Макс. довжина запиту разом із '\n'
constexpr size_t MAX_RESP_FRAME = 4096; // Макс. довжина відповіді/події разом із '\n'
constexpr size_t RECV_BUF_SIZE = 4096;

// Формування мітки часу для CSV-журналу
std::string current_timestamp() {
    using namespace std::chrono;
    auto now = system_clock::now();
    auto ms = duration_cast<milliseconds>(now.time_since_epoch()) % 1000;
    std::time_t t = system_clock::to_time_t(now);
    std::tm tm_buf{};
    localtime_s(&tm_buf, &t);

    char buf[32];
    std::strftime(buf, sizeof(buf), "%Y-%m-%d %H:%M:%S", &tm_buf);
    char out[40];
    std::snprintf(out, sizeof(out), "%s.%03lld", buf, static_cast<long long>(ms.count()));
    return out;
}

// Гарантована відправка всіх байтів у потоковий TCP-сокет (обробка часткових send)
bool send_all(SOCKET s, const std::string& data) {
    size_t total_sent = 0;
    while (total_sent < data.size()) {
        int chunk = static_cast<int>(data.size() - total_sent);
        int n = send(s, data.data() + total_sent, chunk, 0);
        if (n == SOCKET_ERROR || n == 0) {
            return false;
        }
        total_sent += static_cast<size_t>(n);
    }
    return true;
}

// Підключення до локального сервера 127.0.0.1:<port>
SOCKET connect_to_server(uint16_t port) {
    SOCKET s = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (s == INVALID_SOCKET) return INVALID_SOCKET;

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    if (InetPtonA(AF_INET, "127.0.0.1", &addr.sin_addr) != 1) {
        closesocket(s);
        return INVALID_SOCKET;
    }

    if (connect(s, reinterpret_cast<const sockaddr*>(&addr), sizeof(addr)) == SOCKET_ERROR) {
        closesocket(s);
        return INVALID_SOCKET;
    }
    return s;
}

// Синхронне зчитування одного кадру до '\n' з перевіркою ліміту 4096 байтів (для T7)
bool recv_line_sync(SOCKET s, std::string& rx_buf, std::string& line) {
    while (true) {
        size_t pos = rx_buf.find('\n');
        if (pos != std::string::npos) {
            // pos + 1 — довжина фрейму включно з '\n'
            if (pos + 1 > MAX_RESP_FRAME) {
                return false;
            }
            line = rx_buf.substr(0, pos);
            if (!line.empty() && line.back() == '\r') {
                line.pop_back();
            }
            rx_buf.erase(0, pos + 1);
            return true;
        }
        if (rx_buf.size() >= MAX_RESP_FRAME) {
            return false; // Перевищено ліміт кадру без символу кінця рядка
        }

        char tmp[1024];
        int n = recv(s, tmp, sizeof(tmp), 0);
        if (n <= 0) return false;
        rx_buf.append(tmp, static_cast<size_t>(n));
    }
}

class EventHubClient {
public:
    EventHubClient(std::string client_id, uint16_t port)
        : client_id_(std::move(client_id)), port_(port), pid_(GetCurrentProcessId()) {
        log_file_.open("client_" + client_id_ + ".csv", std::ios::out | std::ios::app);
        if (log_file_.tellp() == 0) {
            log_file_ << "time,pid,role,client_id,id_or_event,operation,result\n";
        }
    }

    ~EventHubClient() {
        stop();
    }

    bool start() {
        sock_ = connect_to_server(port_);
        if (sock_ == INVALID_SOCKET) {
            std::cerr << "[ERROR] Cannot connect to 127.0.0.1:" << port_
                << " (WSA=" << WSAGetLastError() << ")\n";
            return false;
        }

        running_ = true;
        reader_thread_ = std::thread(&EventHubClient::reader_loop, this);

        // Обов'язковий перший запит HELLO для прив'язки client_id до сесії
        std::string resp;
        if (!send_request("HELLO", resp)) {
            std::cerr << "[ERROR] HELLO failed or timed out: " << resp << "\n";
            return false;
        }
        if (resp.find(";OK") == std::string::npos) {
            std::cerr << "[ERROR] Server rejected HELLO: " << resp << "\n";
            return false;
        }

        print_safe("[INFO] Connected as '" + client_id_ + "' (PID=" + std::to_string(pid_) + "). Server: " + resp);
        return true;
    }

    void run_interactive() {
        print_help();
        std::string input;
        while (running_ && std::getline(std::cin, input)) {
            if (!running_) break;
            if (!input.empty() && input.back() == '\r') {
                input.pop_back();
            }
            if (input.empty()) continue;

            std::istringstream iss(input);
            std::string cmd;
            iss >> cmd;
            for (char& c : cmd) {
                c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
            }

            if (cmd == "HELP") {
                print_help();
            }
            else if (cmd == "SLEEP") {
                // Локальна пауза для автоматизації тестів із файлу (T2, T3)
                long long ms = 0;
                if (iss >> ms && ms > 0) {
                    print_safe("[LOCAL] Sleeping " + std::to_string(ms) + " ms...");
                    std::this_thread::sleep_for(std::chrono::milliseconds(ms));
                }
                else {
                    print_safe("[LOCAL] Usage: SLEEP <milliseconds>");
                }
            }
            else if (cmd == "SUB" || cmd == "UNSUB") {
                std::string topic;
                iss >> topic;
                std::string resp;
                if (send_request(cmd + ";" + topic, resp)) {
                    print_safe("  -> " + resp);
                }
            }
            else if (cmd == "PUB") {
                std::string ev_id, topic, value;
                iss >> ev_id >> topic;
                std::getline(iss >> std::ws, value);
                std::string resp;
                if (send_request("PUB;" + ev_id + ";" + topic + ";" + value, resp)) {
                    print_safe("  -> " + resp);
                }
            }
            else if (cmd == "STATS") {
                std::string resp;
                if (send_request("STATS", resp)) {
                    print_safe("  -> " + resp);
                }
            }
            else if (cmd == "PROBE") {
                std::string token;
                iss >> token;
                std::string resp;
                if (send_request("PROBE;" + token, resp)) {
                    print_safe("  -> " + resp);
                }
            }
            else if (cmd == "QUIT") {
                std::string resp;
                if (send_request("QUIT", resp)) {
                    print_safe("  -> " + resp);
                }
                break;
            }
            else if (cmd == "RAW") {
                // Відправка сирого кадру без перевірок (для тесту валідації T4)
                std::string raw_line;
                std::getline(iss >> std::ws, raw_line);
                raw_line += "\n";
                log_event("-", "RAW", "len=" + std::to_string(raw_line.size()));

                {
                    std::lock_guard<std::mutex> lk(resp_mtx_);
                    waiting_any_raw_ = true;
                    last_response_.clear();
                }

                if (!send_all(sock_, raw_line)) {
                    print_safe("[ERROR] Failed to send raw frame");
                    break;
                }

                std::unique_lock<std::mutex> lk(resp_mtx_);
                if (resp_cv_.wait_for(lk, std::chrono::seconds(3), [&] { return !waiting_any_raw_ || !running_; })) {
                    if (!last_response_.empty()) print_safe("  -> " + last_response_);
                }
                else {
                    waiting_any_raw_ = false;
                    print_safe("  -> [NO RESPONSE / TIMEOUT]");
                }
            }
            else {
                print_safe("[LOCAL] Unknown command. Type HELP for list of commands.");
            }
        }
        stop();
    }

    void stop() {
        bool expected = true;
        if (!running_.compare_exchange_strong(expected, false)) return;

        if (sock_ != INVALID_SOCKET) {
            shutdown(sock_, SD_BOTH);
            closesocket(sock_);
            sock_ = INVALID_SOCKET;
        }
        resp_cv_.notify_all();
        if (reader_thread_.joinable()) {
            reader_thread_.join();
        }
    }

private:
    bool send_request(const std::string& op_payload, std::string& out_response) {
        if (!running_) return false;

        int req_id = next_req_id_++;
        std::string frame = "REQ;" + std::to_string(req_id) + ";" + client_id_ + ";" + op_payload + "\n";

        if (frame.size() > MAX_REQ_FRAME) {
            out_response = "LOCAL_ERR_TOO_LONG";
            log_event(std::to_string(req_id), op_payload, out_response);
            print_safe("[LOCAL] Request exceeds 512 bytes (" + std::to_string(frame.size()) + " B). Not sent.");
            return false;
        }

        {
            std::lock_guard<std::mutex> lk(resp_mtx_);
            pending_req_id_ = req_id;
            has_response_ = false;
            last_response_.clear();
        }

        if (!send_all(sock_, frame)) {
            log_event(std::to_string(req_id), op_payload, "SEND_FAILED");
            print_safe("[ERROR] Connection lost while sending.");
            running_ = false;
            return false;
        }

        std::unique_lock<std::mutex> lk(resp_mtx_);
        // Тайм-аут очікування відповіді 10 с (розділ 13 методички)
        bool ok = resp_cv_.wait_for(lk, std::chrono::seconds(10), [&] {
            return has_response_ || !running_;
            });

        pending_req_id_ = -1;
        if (!ok) {
            out_response = "TIMEOUT";
            log_event(std::to_string(req_id), op_payload, "TIMEOUT");
            print_safe("[ERROR] Request " + std::to_string(req_id) + " timed out.");
            return false;
        }
        if (!has_response_) {
            out_response = "DISCONNECTED";
            log_event(std::to_string(req_id), op_payload, "DISCONNECTED");
            return false;
        }

        out_response = last_response_;
        log_event(std::to_string(req_id), op_payload, out_response);
        return true;
    }

    void reader_loop() {
        std::string rx_buffer;
        char temp[RECV_BUF_SIZE];

        while (running_) {
            int n = recv(sock_, temp, sizeof(temp), 0);
            if (n <= 0) {
                if (running_) {
                    print_safe("\n[INFO] Server closed connection (EOF / disconnect).");
                    running_ = false;
                    resp_cv_.notify_all();
                }
                break;
            }

            rx_buffer.append(temp, static_cast<size_t>(n));

            size_t pos = 0;
            while ((pos = rx_buffer.find('\n')) != std::string::npos) {
                // Перевірка ліміту 4096 байтів включно з '\n'
                if (pos + 1 > MAX_RESP_FRAME) {
                    log_event("ERR", "RECV", "FRAME_TOO_LARGE");
                    print_safe("\n[ERROR] Incoming frame exceeded 4096 bytes. Closing connection.");
                    running_ = false;
                    resp_cv_.notify_all();
                    return;
                }

                std::string line = rx_buffer.substr(0, pos);
                if (!line.empty() && line.back() == '\r') {
                    line.pop_back();
                }
                rx_buffer.erase(0, pos + 1);
                handle_incoming_line(line);
            }

            // Якщо накопичилося >= 4096 байтів, а '\n' досі немає — порушення протоколу
            if (rx_buffer.size() >= MAX_RESP_FRAME) {
                log_event("ERR", "RECV", "UNTERMINATED_OVERSIZED_FRAME");
                print_safe("\n[ERROR] Unterminated frame exceeded 4096 bytes. Closing connection.");
                running_ = false;
                resp_cv_.notify_all();
                return;
            }
        }
    }

    void handle_incoming_line(const std::string& line) {
        if (line.rfind("EVT;", 0) == 0) {
            // Асинхронне push-повідомлення від сервера
            log_event("EVT", "PUSH", line);
            print_safe("\n[PUSH] " + line);
            return;
        }

        if (line.rfind("RES;", 0) == 0) {
            size_t p1 = line.find(';');
            size_t p2 = line.find(';', p1 + 1);
            int resp_id = -1;
            if (p1 != std::string::npos && p2 != std::string::npos) {
                try {
                    resp_id = std::stoi(line.substr(p1 + 1, p2 - (p1 + 1)));
                }
                catch (...) {
                    resp_id = -1;
                }
            }

            std::lock_guard<std::mutex> lk(resp_mtx_);
            if (waiting_any_raw_) {
                last_response_ = line;
                waiting_any_raw_ = false;
                resp_cv_.notify_all();
            }
            else if (resp_id == pending_req_id_) {
                last_response_ = line;
                has_response_ = true;
                resp_cv_.notify_all();
            }
            else {
                print_safe("\n[UNEXPECTED RES] " + line);
            }
            return;
        }

        print_safe("\n[UNKNOWN FRAME] " + line);
    }

    void print_safe(const std::string& msg) {
        std::lock_guard<std::mutex> lk(io_mtx_);
        std::cout << msg << std::endl;
    }

    void log_event(const std::string& id_or_evt, const std::string& op, const std::string& res) {
        std::lock_guard<std::mutex> lk(log_mtx_);
        if (log_file_.is_open()) {
            log_file_ << current_timestamp() << "," << pid_ << ",CLIENT," << client_id_ << ","
                << id_or_evt << ",\"" << op << "\",\"" << res << "\"\n";
            log_file_.flush();
        }
    }

    void print_help() {
        print_safe(
            "Available commands:\n"
            "  SUB <TEMP|BUILD>\n"
            "  UNSUB <TEMP|BUILD>\n"
            "  PUB <event_id> <TEMP|BUILD> <value>\n"
            "  STATS\n"
            "  PROBE <token>\n"
            "  SLEEP <ms>               (local delay for scripted tests)\n"
            "  RAW <raw_protocol_line>  (for T4 validation tests)\n"
            "  QUIT\n"
        );
    }

    std::string client_id_;
    uint16_t port_;
    DWORD pid_;
    SOCKET sock_ = INVALID_SOCKET;
    std::atomic<bool> running_{ false };
    std::atomic<int> next_req_id_{ 1 };

    std::thread reader_thread_;
    std::mutex io_mtx_;
    std::mutex log_mtx_;
    std::ofstream log_file_;

    std::mutex resp_mtx_;
    std::condition_variable resp_cv_;
    int pending_req_id_ = -1;
    bool has_response_ = false;
    bool waiting_any_raw_ = false;
    std::string last_response_;
};

// Навантажувальний експеримент T7 (N = 1, 5, 10 клієнтів L1..LN, по 50 PROBE)
void run_benchmark(uint16_t port, int num_clients) {
    if (num_clients < 1 || num_clients > 10) {
        std::cerr << "[BENCH] N must be between 1 and 10 (valid IDs are L1..L10).\n";
        return;
    }

    constexpr int PROBES_PER_CLIENT = 50;
    std::vector<SOCKET> sockets(num_clients, INVALID_SOCKET);
    std::vector<std::string> rx_buffers(num_clients);

    auto cleanup_all = [&]() {
        for (SOCKET& s : sockets) {
            if (s != INVALID_SOCKET) {
                shutdown(s, SD_BOTH);
                closesocket(s);
                s = INVALID_SOCKET;
            }
        }
        };

    // 1. Відкриваємо N з'єднань та виконуємо HELLO до старту таймера
    for (int i = 0; i < num_clients; ++i) {
        std::string id = "L" + std::to_string(i + 1);
        sockets[i] = connect_to_server(port);
        if (sockets[i] == INVALID_SOCKET) {
            std::cerr << "[BENCH] Failed to connect " << id << "\n";
            cleanup_all();
            return;
        }
        std::string hello = "REQ;1;" + id + ";HELLO\n";
        std::string resp;
        if (!send_all(sockets[i], hello) || !recv_line_sync(sockets[i], rx_buffers[i], resp) ||
            resp.find(";OK") == std::string::npos) {
            std::cerr << "[BENCH] HELLO failed for " << id << ": " << resp << "\n";
            cleanup_all();
            return;
        }
    }

    std::atomic<int> ready_count{ 0 };
    std::atomic<bool> start_flag{ false };
    std::atomic<long long> success_count{ 0 };
    std::atomic<long long> error_count{ 0 };
    std::atomic<long long> total_rtt_us{ 0 };

    std::vector<std::thread> workers;
    workers.reserve(num_clients);

    for (int i = 0; i < num_clients; ++i) {
        workers.emplace_back([&, i]() {
            std::string id = "L" + std::to_string(i + 1);
            SOCKET s = sockets[i];
            std::string& rx = rx_buffers[i];

            ready_count++;
            while (!start_flag.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }

            for (int p = 1; p <= PROBES_PER_CLIENT; ++p) {
                int req_id = p + 1;
                std::string token = id + "_tok_" + std::to_string(p);
                std::string req = "REQ;" + std::to_string(req_id) + ";" + id + ";PROBE;" + token + "\n";
                std::string expected = "RES;" + std::to_string(req_id) + ";OK;" + token;

                auto t0 = std::chrono::steady_clock::now();
                std::string resp;
                bool ok = send_all(s, req) && recv_line_sync(s, rx, resp) && (resp == expected);
                auto t1 = std::chrono::steady_clock::now();

                if (ok) {
                    auto rtt = std::chrono::duration_cast<std::chrono::microseconds>(t1 - t0).count();
                    total_rtt_us += rtt;
                    success_count++;
                }
                else {
                    error_count++;
                }
            }
            });
    }

    while (ready_count.load() < num_clients) {
        std::this_thread::yield();
    }

    // 2. Замір серії монотонним годинником
    auto series_start = std::chrono::steady_clock::now();
    start_flag.store(true, std::memory_order_release);

    for (auto& w : workers) {
        w.join();
    }
    auto series_end = std::chrono::steady_clock::now();

    double T_sec = std::chrono::duration<double>(series_end - series_start).count();
    long long S = success_count.load();
    long long E = error_count.load();
    double avg_rtt_ms = (S > 0) ? (static_cast<double>(total_rtt_us.load()) / 1000.0 / S) : 0.0;
    double throughput = (T_sec > 0.0) ? (S / T_sec) : 0.0;

    std::cout << "\n=== T7 Benchmark Results (N = " << num_clients << ") ===\n"
        << "S / E        : " << S << " / " << E << "\n"
        << "T, s         : " << std::fixed << std::setprecision(4) << T_sec << "\n"
        << "Avg RTT, ms  : " << std::fixed << std::setprecision(3) << avg_rtt_ms << "\n"
        << "Throughput   : " << std::fixed << std::setprecision(1) << throughput << " req/s\n"
        << "=========================================\n"
        << "Press Enter to close connections (record server RAM before pressing Enter)...";
    std::cin.get();

    // 3. Коректне завершення всіх сесій
    for (int i = 0; i < num_clients; ++i) {
        std::string id = "L" + std::to_string(i + 1);
        std::string quit = "REQ;" + std::to_string(PROBES_PER_CLIENT + 2) + ";" + id + ";QUIT\n";
        std::string resp;
        send_all(sockets[i], quit);
        recv_line_sync(sockets[i], rx_buffers[i], resp);
    }
    cleanup_all();
}

int main(int argc, char* argv[]) {
    uint16_t port = 50707;
    std::string client_id = "A";
    int bench_n = 0;

    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--port" && i + 1 < argc) {
            port = static_cast<uint16_t>(std::stoi(argv[++i]));
        }
        else if (arg == "--id" && i + 1 < argc) {
            client_id = argv[++i];
        }
        else if (arg == "--bench" && i + 1 < argc) {
            bench_n = std::stoi(argv[++i]);
        }
    }

    WSADATA wsa{};
    int rc = WSAStartup(MAKEWORD(2, 2), &wsa);
    if (rc != 0) {
        std::cerr << "WSAStartup failed: " << rc << "\n";
        return 1;
    }

    if (bench_n > 0) {
        run_benchmark(port, bench_n);
    }
    else {
        EventHubClient client(client_id, port);
        if (client.start()) {
            client.run_interactive();
        }
    }

    WSACleanup();
    return 0;
}