#define WIN32_LEAN_AND_MEAN
#define NOMINMAX

#include <winsock2.h>
#include <ws2tcpip.h>
#include <windows.h>

#include <atomic>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <fstream>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <vector>

#pragma comment(lib, "Ws2_32.lib")

namespace {

    using namespace std;
    using namespace std::chrono_literals;

    constexpr unsigned short Port = 50707;
    constexpr wchar_t ArchivePipe[] = LR"(\\.\pipe\EventHubArchive)";
    constexpr size_t MaxRequestBytes = 512;  // Разом із LF.
    constexpr size_t MaxClients = 16;
    constexpr size_t MaxEvents = 20;

    atomic<bool> stopping{ false };

    BOOL WINAPI onConsoleControl(DWORD event)
    {
        if (event == CTRL_C_EVENT || event == CTRL_BREAK_EVENT) {
            stopping = true;
            return TRUE;
        }
        return FALSE;
    }

    vector<string> splitFields(const string& line)
    {
        vector<string> fields;
        size_t start = 0;

        while (true) {
            const size_t end = line.find(';', start);
            if (end == string::npos) {
                fields.push_back(line.substr(start));
                return fields;
            }

            fields.push_back(line.substr(start, end - start));
            start = end + 1;
        }
    }

    bool parseRequestId(const string& text, uint64_t& id)
    {
        const char* end = text.data() + text.size();
        const auto result = from_chars(text.data(), end, id);
        return result.ec == errc{} && result.ptr == end && id > 0;
    }

    bool validClientId(const string& id)
    {
        if (id == "A" || id == "B" || id == "C" || id == "L10") {
            return true;
        }

        return id.size() == 2 && id[0] == 'L' && id[1] >= '1' && id[1] <= '9';
    }

    bool validToken(const string& text)
    {
        if (text.empty() || text.size() > 64) {
            return false;
        }

        for (unsigned char ch : text) {
            const bool letter = (ch >= 'A' && ch <= 'Z') ||
                (ch >= 'a' && ch <= 'z');
            const bool digit = ch >= '0' && ch <= '9';
            if (!letter && !digit && ch != '_' && ch != '-' && ch != '.') {
                return false;
            }
        }

        return true;
    }

    bool validValue(const string& text)
    {
        if (text.empty() || text.size() > 128) {
            return false;
        }

        for (unsigned char ch : text) {
            if (ch < ' ' || ch > '~' || ch == ';') {
                return false;
            }
        }

        return true;
    }

    int topicIndex(const string& topic)
    {
        if (topic == "TEMP") {
            return 0;
        }
        if (topic == "BUILD") {
            return 1;
        }
        return -1;
    }

    struct Client {
        explicit Client(SOCKET socket) : socket(socket) {}

        const SOCKET socket;
        mutex writeMutex;
        bool writable = true;
        atomic<bool> finished{ false };

        string id;
        bool subscribed[2] = { false, false };
        set<uint64_t> requestIds;
    };

    bool sendFrame(Client& client, const string& frame)
    {
        lock_guard<mutex> lock(client.writeMutex);

        if (!client.writable) {
            return false;
        }

        size_t sent = 0;
        while (sent < frame.size()) {
            const int count = send(
                client.socket,
                frame.data() + sent,
                static_cast<int>(frame.size() - sent),
                0
            );

            if (count <= 0) {
                client.writable = false;
                shutdown(client.socket, SD_BOTH);
                return false;
            }

            sent += static_cast<size_t>(count);
        }

        return true;
    }

    enum class ArchiveResult { Ack, Unavailable, Busy, Unknown };

    class ArchiveConnection {
    public:
        ~ArchiveConnection()
        {
            close();
        }

        ArchiveResult exchange(const string& command, const string& expectedAck)
        {
            unique_lock<timed_mutex> lock(ioMutex, defer_lock);
            if (!lock.try_lock_for(2s)) {
                return ArchiveResult::Busy;
            }

            if (pipe == INVALID_HANDLE_VALUE && !connect()) {
                return ArchiveResult::Unavailable;
            }

            HANDLE event = CreateEventW(nullptr, TRUE, FALSE, nullptr);
            if (event == nullptr) {
                return ArchiveResult::Unavailable;
            }

            // Один рядок = одне повідомлення Win32 named pipe.
            OVERLAPPED operation{};
            operation.hEvent = event;

            char reply[512]{};
            DWORD received = 0;

            BOOL completed = TransactNamedPipe(
                pipe,
                const_cast<char*>(command.data()),
                static_cast<DWORD>(command.size()),
                reply,
                static_cast<DWORD>(sizeof(reply)),
                &received,
                &operation
            );

            if (!completed && GetLastError() == ERROR_IO_PENDING) {
                const DWORD waitResult = WaitForSingleObject(event, 3000);

                if (waitResult == WAIT_OBJECT_0) {
                    completed = GetOverlappedResult(
                        pipe, &operation, &received, FALSE
                    );
                }
                else {
                    CancelIoEx(pipe, &operation);
                    // Дочекатися скасування перед звільненням буферів операції.
                    DWORD ignored = 0;
                    GetOverlappedResult(pipe, &operation, &ignored, TRUE);
                }
            }

            CloseHandle(event);

            if (!completed || string(reply, received) != expectedAck) {
                close();
                return ArchiveResult::Unknown;
            }

            return ArchiveResult::Ack;
        }

    private:
        timed_mutex ioMutex;
        HANDLE pipe = INVALID_HANDLE_VALUE;

        bool connect()
        {
            pipe = CreateFileW(
                ArchivePipe, GENERIC_READ | GENERIC_WRITE, 0, nullptr,
                OPEN_EXISTING, FILE_FLAG_OVERLAPPED, nullptr
            );

            if (pipe == INVALID_HANDLE_VALUE) {
                return false;
            }

            DWORD mode = PIPE_READMODE_MESSAGE;
            if (!SetNamedPipeHandleState(pipe, &mode, nullptr, nullptr)) {
                close();
                return false;
            }

            return true;
        }

        void close()
        {
            if (pipe != INVALID_HANDLE_VALUE) {
                CloseHandle(pipe);
                pipe = INVALID_HANDLE_VALUE;
            }
        }
    };

    class Broker {
    public:
        Broker() : journal("broker_journal.csv", ios::out | ios::trunc)
        {
            journal << "unix_ms,pid,role,client_id,request_id,operation,result,event_id\n";
        }

        bool journalReady() const
        {
            return journal.good();
        }

        void serve(const shared_ptr<Client>& client)
        {
            log("-", 0, "CONNECT", "OK");
            string pending;
            bool keepReading = true;
            string disconnectReason = "STOP";

            while (keepReading && !stopping) {
                fd_set readable;
                FD_ZERO(&readable);
                FD_SET(client->socket, &readable);
                timeval timeout{ 0, 200000 };

                const int ready = select(0, &readable, nullptr, nullptr, &timeout);
                if (ready == SOCKET_ERROR) {
                    disconnectReason = "SOCKET_ERROR";
                    break;
                }
                if (ready == 0) {
                    continue;
                }

                char buffer[1024];
                const int received = recv(client->socket, buffer, sizeof(buffer), 0);
                if (received <= 0) {
                    disconnectReason = received == 0 ? "EOF" : "SOCKET_ERROR";
                    break;
                }

                pending.append(buffer, static_cast<size_t>(received));

                // Один recv може повернути кілька рядків або лише частину рядка.
                size_t newline;
                while ((newline = pending.find('\n')) != string::npos) {
                    if (newline >= MaxRequestBytes) {
                        respond(*client, 0, "FRAME", "ERR;BAD_REQUEST");
                        disconnectReason = "FRAME_TOO_LONG";
                        keepReading = false;
                        break;
                    }

                    string line = pending.substr(0, newline);
                    pending.erase(0, newline + 1);
                    if (!line.empty() && line.back() == '\r') {
                        line.pop_back();
                    }

                    if (!handle(client, line)) {
                        disconnectReason = "SESSION_CLOSED";
                        keepReading = false;
                        break;
                    }
                }

                if (keepReading && pending.size() >= MaxRequestBytes) {
                    respond(*client, 0, "FRAME", "ERR;BAD_REQUEST");
                    disconnectReason = "FRAME_TOO_LONG";
                    break;
                }
            }

            {
                lock_guard<mutex> lock(stateMutex);
                if (!client->id.empty()) {
                    clients.erase(client->id);
                }
            }

            {
                lock_guard<mutex> lock(client->writeMutex);
                client->writable = false;
                shutdown(client->socket, SD_BOTH);
                closesocket(client->socket);
            }

            log(client->id, 0, "DISCONNECT", disconnectReason);
            client->finished = true;
        }

    private:
        mutex stateMutex;
        mutex journalMutex;
        timed_mutex publicationMutex;

        map<string, shared_ptr<Client>> clients;
        set<string> acceptedIds;
        int counts[2] = { 0, 0 };
        bool publicationUncertain = false;

        ArchiveConnection archive;
        ofstream journal;

        void log(const string& clientId, uint64_t requestId,
            const string& operation, const string& result,
            const string& eventId = "-")
        {
            const auto ms = chrono::duration_cast<chrono::milliseconds>(
                chrono::system_clock::now().time_since_epoch()
            ).count();

            lock_guard<mutex> lock(journalMutex);
            journal << ms << ',' << GetCurrentProcessId() << ",Broker,"
                << (clientId.empty() ? "-" : clientId) << ',' << requestId << ','
                << operation << ',' << result << ',' << eventId << '\n';
            journal.flush();
        }

        bool respond(Client& client, uint64_t requestId, const string& operation,
            const string& result, const string& eventId = "-")
        {
            const string frame = "RES;" + to_string(requestId) + ";" + result + "\n";
            const bool sent = sendFrame(client, frame);
            log(client.id, requestId, operation,
                sent ? result.substr(0, result.find(';')) : "SEND_FAILED", eventId);
            return sent;
        }

        bool handle(const shared_ptr<Client>& client, const string& line)
        {
            const vector<string> fields = splitFields(line);
            uint64_t requestId = 0;

            if (fields.size() < 4 || fields[0] != "REQ" ||
                !parseRequestId(fields[1], requestId)) {
                return respond(*client, 0, "REQUEST", "ERR;BAD_REQUEST");
            }

            if (!client->requestIds.insert(requestId).second) {
                return respond(*client, requestId, "REQUEST", "ERR;DUPLICATE");
            }

            const string& id = fields[2];
            const string& op = fields[3];

            if (op == "HELLO") {
                if (fields.size() != 4 || !validClientId(id)) {
                    return respond(*client, requestId, op, "ERR;BAD_REQUEST");
                }
                if (!client->id.empty()) {
                    return respond(*client, requestId, op, "ERR;BAD_STATE");
                }

                bool registered;
                {
                    lock_guard<mutex> lock(stateMutex);
                    registered = clients.emplace(id, client).second;
                    if (registered) {
                        client->id = id;
                    }
                }

                return respond(*client, requestId, op,
                    registered ? "OK" : "ERR;CONFLICT");
            }

            if (client->id.empty() || client->id != id) {
                return respond(*client, requestId, "REQUEST", "ERR;BAD_STATE");
            }

            if (op == "QUIT" && fields.size() == 4) {
                respond(*client, requestId, op, "OK");
                return false;
            }

            if ((op == "SUB" || op == "UNSUB") && fields.size() == 5) {
                const int topic = topicIndex(fields[4]);
                if (topic < 0) {
                    return respond(*client, requestId, op, "ERR;BAD_REQUEST");
                }

                {
                    lock_guard<mutex> lock(stateMutex);
                    client->subscribed[topic] = op == "SUB";
                }
                return respond(*client, requestId, op, "OK");
            }

            if (op == "STATS" && fields.size() == 4) {
                return respond(*client, requestId, op, stats());
            }

            if (op == "PROBE" && fields.size() == 5 && validToken(fields[4])) {
                const string& token = fields[4];
                const ArchiveResult result = archive.exchange(
                    "PROBE;" + token + "\n", "ACK;PROBE;" + token + "\n"
                );

                if (result == ArchiveResult::Ack) {
                    return respond(*client, requestId, op, "OK;" + token);
                }
                return respond(*client, requestId, op,
                    result == ArchiveResult::Busy ?
                    "ERR;BUSY" : "ERR;HELPER_ERROR");
            }

            if (op == "PUB" && fields.size() == 7 && validToken(fields[4]) &&
                topicIndex(fields[5]) >= 0 && validValue(fields[6])) {
                return publish(*client, requestId, fields[4], fields[5], fields[6]);
            }

            if (op == "SUB" || op == "UNSUB" || op == "STATS" ||
                op == "PROBE" || op == "PUB" || op == "QUIT") {
                return respond(*client, requestId, op, "ERR;BAD_REQUEST");
            }

            return respond(*client, requestId, "UNKNOWN_OP", "ERR;UNKNOWN_OP");
        }

        string stats()
        {
            lock_guard<mutex> lock(stateMutex);
            string reply = "OK;TEMP=" + to_string(counts[0]) +
                ";BUILD=" + to_string(counts[1]);

            for (int topic = 0; topic < 2; ++topic) {
                reply += topic == 0 ? ";TEMP_SUBS=" : ";BUILD_SUBS=";
                bool first = true;

                for (const auto& [id, client] : clients) {
                    if (client->subscribed[topic]) {
                        if (!first) {
                            reply += ",";
                        }
                        reply += id;
                        first = false;
                    }
                }
            }

            return reply;
        }

        bool publish(Client& author, uint64_t requestId, const string& eventId,
            const string& topic, const string& value)
        {
            // Синхронізуємо PUB, але не блокуємо SUB, UNSUB і STATS
            // на час очікування відповіді від архіву.
            unique_lock<timed_mutex> lock(publicationMutex, defer_lock);
            if (!lock.try_lock_for(2s)) {
                return respond(author, requestId, "PUB", "ERR;BUSY", eventId);
            }

            if (acceptedIds.count(eventId) != 0) {
                return respond(author, requestId, "PUB", "ERR;DUPLICATE", eventId);
            }
            if (publicationUncertain) {
                return respond(author, requestId, "PUB", "ERR;HELPER_ERROR", eventId);
            }
            if (acceptedIds.size() >= MaxEvents) {
                return respond(author, requestId, "PUB", "ERR;BUSY", eventId);
            }

            const ArchiveResult result = archive.exchange(
                "SAVE;" + eventId + ";" + topic + ";" + value + "\n",
                "ACK;SAVE;" + eventId + "\n"
            );

            if (result != ArchiveResult::Ack) {
                if (result == ArchiveResult::Unknown) {
                    // Архів міг записати подію, але ACK міг загубитися.
                    publicationUncertain = true;
                    log(author.id, requestId, "ARCHIVE", "UNKNOWN_RESULT", eventId);
                }
                return respond(author, requestId, "PUB",
                    result == ArchiveResult::Busy ?
                    "ERR;BUSY" : "ERR;HELPER_ERROR", eventId);
            }

            const int index = topicIndex(topic);
            vector<pair<string, shared_ptr<Client>>> recipients;

            {
                lock_guard<mutex> stateLock(stateMutex);
                acceptedIds.insert(eventId);
                ++counts[index];

                for (const auto& [id, client] : clients) {
                    if (client->subscribed[index]) {
                        recipients.emplace_back(id, client);
                    }
                }
            }

            const bool responded = respond(author, requestId, "PUB", "OK", eventId);
            const string event = "EVT;EVENT;" + eventId + ";" + topic + ";" + value + "\n";

            for (const auto& [id, client] : recipients) {
                const bool sent = sendFrame(*client, event);
                log(id, 0, "EVENT", sent ? "SENT" : "SEND_FAILED", eventId);
            }

            return responded;
        }
    };

    struct Worker {
        shared_ptr<Client> client;
        thread task;
    };

} // namespace

int main()
{
    WSADATA winsock{};
    const int startupCode = WSAStartup(MAKEWORD(2, 2), &winsock);
    if (startupCode != 0) {
        cerr << "WSAStartup failed: " << startupCode << '\n';
        return 1;
    }

    Broker broker;
    if (!broker.journalReady()) {
        cerr << "Cannot open broker_journal.csv\n";
        WSACleanup();
        return 1;
    }

    const SOCKET listener = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (listener == INVALID_SOCKET) {
        cerr << "socket failed: " << WSAGetLastError() << '\n';
        WSACleanup();
        return 1;
    }

    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(Port);
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);

    if (bind(listener, reinterpret_cast<const sockaddr*>(&address),
        sizeof(address)) == SOCKET_ERROR ||
        listen(listener, SOMAXCONN) == SOCKET_ERROR) {
        cerr << "bind/listen failed: " << WSAGetLastError() << '\n';
        closesocket(listener);
        WSACleanup();
        return 1;
    }

    if (!SetConsoleCtrlHandler(onConsoleControl, TRUE)) {
        cerr << "SetConsoleCtrlHandler failed: " << GetLastError() << '\n';
        closesocket(listener);
        WSACleanup();
        return 1;
    }

    cout << "Broker PID " << GetCurrentProcessId()
        << " | listening on 127.0.0.1:" << Port
        << " | Ctrl+C to stop" << endl;

    vector<Worker> workers;
    workers.reserve(MaxClients);
    int exitCode = 0;

    while (!stopping) {
        for (auto it = workers.begin(); it != workers.end();) {
            if (it->client->finished) {
                it->task.join();
                it = workers.erase(it);
            }
            else {
                ++it;
            }
        }

        fd_set readable;
        FD_ZERO(&readable);
        FD_SET(listener, &readable);
        timeval timeout{ 0, 200000 };

        const int ready = select(0, &readable, nullptr, nullptr, &timeout);
        if (ready == SOCKET_ERROR) {
            cerr << "select failed: " << WSAGetLastError() << '\n';
            exitCode = 1;
            break;
        }
        if (ready == 0) {
            continue;
        }

        const SOCKET accepted = accept(listener, nullptr, nullptr);
        if (accepted == INVALID_SOCKET) {
            cerr << "accept failed: " << WSAGetLastError() << '\n';
            continue;
        }

        const DWORD sendTimeoutMs = 400;
        if (workers.size() >= MaxClients ||
            setsockopt(accepted, SOL_SOCKET, SO_SNDTIMEO,
                reinterpret_cast<const char*>(&sendTimeoutMs),
                sizeof(sendTimeoutMs)) == SOCKET_ERROR) {
            closesocket(accepted);
            continue;
        }

        try {
            auto client = make_shared<Client>(accepted);
            workers.push_back({
                client, thread([&broker, client] { broker.serve(client); })
                });
        }
        catch (const exception& error) {
            cerr << "Cannot start client worker: " << error.what() << '\n';
            closesocket(accepted);
        }
    }

    stopping = true;
    closesocket(listener);
    for (auto& worker : workers) {
        worker.task.join();
    }

    SetConsoleCtrlHandler(onConsoleControl, FALSE);
    WSACleanup();
    return exitCode;
}