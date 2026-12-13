#define WIN32_LEAN_AND_MEAN
#include <windows.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <fstream>
#include <iostream>
#include <mutex>
#include <set>
#include <string>
#include <vector>

namespace {

    using namespace std;

    constexpr wchar_t ArchivePipe[] = LR"(\\.\pipe\EventHubArchive)";
    constexpr size_t MaxPipeMessage = 512;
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

    string current_timestamp()
    {
        using namespace chrono;
        const auto now = system_clock::now();
        const auto ms = duration_cast<milliseconds>(now.time_since_epoch()) % 1000;
        time_t t = system_clock::to_time_t(now);
        tm tm_buf{};
        localtime_s(&tm_buf, &t);

        char buf[32]{};
        strftime(buf, sizeof(buf), "%Y-%m-%d %H:%M:%S", &tm_buf);
        char out[40]{};
        snprintf(out, sizeof(out), "%s.%03lld", buf,
            static_cast<long long>(ms.count()));
        return out;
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

    string normalizeCommand(const string& raw)
    {
        string line = raw;
        while (!line.empty() && (line.back() == '\n' || line.back() == '\r')) {
            line.pop_back();
        }
        return line;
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

    class ArchiveService {
    public:
        ArchiveService()
        {
            events_.open("events.csv", ios::out | ios::trunc);
            events_ << "event_id,topic,value\n";

            journal_.open("archive_journal.csv", ios::out | ios::trunc);
            journal_ << "time,pid,role,operation,result,event_id\n";

            if (!events_.good() || !journal_.good()) {
                cerr << "[Archive] Cannot open output files\n";
            }
        }

        bool ready() const
        {
            return events_.good() && journal_.good();
        }

        void shutdown()
        {
            lock_guard<mutex> lock(ioMutex_);
            events_.flush();
            journal_.flush();
        }

        void run()
        {
            while (!stopping) {
                const HANDLE pipe = CreateNamedPipeW(
                    ArchivePipe,
                    PIPE_ACCESS_DUPLEX,
                    PIPE_TYPE_MESSAGE | PIPE_READMODE_MESSAGE | PIPE_WAIT,
                    1,
                    static_cast<DWORD>(MaxPipeMessage),
                    static_cast<DWORD>(MaxPipeMessage),
                    0,
                    nullptr
                );

                if (pipe == INVALID_HANDLE_VALUE) {
                    cerr << "[Archive] CreateNamedPipeW failed: "
                        << GetLastError() << '\n';
                    return;
                }

                const BOOL connected = ConnectNamedPipe(pipe, nullptr)
                    ? TRUE
                    : (GetLastError() == ERROR_PIPE_CONNECTED);

                if (!connected) {
                    cerr << "[Archive] ConnectNamedPipe failed: "
                        << GetLastError() << '\n';
                    CloseHandle(pipe);
                    return;
                }

                serveClient(pipe);

                DisconnectNamedPipe(pipe);
                CloseHandle(pipe);
            }
        }

    private:
        ofstream events_;
        ofstream journal_;
        mutex ioMutex_;
        set<string> savedIds_;

        bool serveClient(HANDLE pipe)
        {
            while (!stopping) {
                char request[MaxPipeMessage]{};
                DWORD received = 0;

                if (!ReadFile(pipe, request, sizeof(request), &received, nullptr)) {
                    const DWORD err = GetLastError();
                    if (err == ERROR_BROKEN_PIPE || err == ERROR_PIPE_NOT_CONNECTED) {
                        return true;
                    }
                    cerr << "[Archive] ReadFile failed: " << err << '\n';
                    return false;
                }

                if (received == 0 || received > MaxPipeMessage) {
                    return true;
                }

                const string response = handleCommand(
                    string(request, received)
                );

                DWORD sent = 0;
                if (!WriteFile(
                    pipe,
                    response.data(),
                    static_cast<DWORD>(response.size()),
                    &sent,
                    nullptr
                ) || sent != response.size()) {
                    cerr << "[Archive] WriteFile failed: "
                        << GetLastError() << '\n';
                    return false;
                }
            }

            return true;
        }

        string handleCommand(const string& rawCommand)
        {
            const string line = normalizeCommand(rawCommand);
            const vector<string> fields = splitFields(line);

            if (fields.empty()) {
                log("REQUEST", "BAD_REQUEST", "-");
                return "ERR;BAD_REQUEST\n";
            }

            const string& op = fields[0];

            if (op == "PROBE") {
                if (fields.size() != 2 || !validToken(fields[1])) {
                    log("PROBE", "BAD_REQUEST", "-");
                    return "ERR;BAD_REQUEST\n";
                }

                log("PROBE", "ACK", fields[1]);
                return "ACK;PROBE;" + fields[1] + '\n';
            }

            if (op == "SAVE") {
                if (fields.size() != 4 || !validToken(fields[1]) ||
                    topicIndex(fields[2]) < 0 || !validValue(fields[3])) {
                    log("SAVE", "BAD_REQUEST", "-");
                    return "ERR;BAD_REQUEST\n";
                }

                const string& eventId = fields[1];
                const string& topic = fields[2];
                const string& value = fields[3];

                if (savedIds_.count(eventId) != 0) {
                    log("SAVE", "DUPLICATE", eventId);
                    return "ERR;DUPLICATE\n";
                }

                if (savedIds_.size() >= MaxEvents) {
                    log("SAVE", "BUSY", eventId);
                    return "ERR;BUSY\n";
                }

                events_ << eventId << ',' << topic << ',' << value << '\n';
                events_.flush();
                savedIds_.insert(eventId);

                log("SAVE", "ACK", eventId);
                return "ACK;SAVE;" + eventId + '\n';
            }

            log(op, "UNKNOWN_OP", "-");
            return "ERR;UNKNOWN_OP\n";
        }

        void log(const string& operation, const string& result,
            const string& eventId)
        {
            lock_guard<mutex> lock(ioMutex_);
            journal_ << current_timestamp() << ',' << GetCurrentProcessId()
                << ",Archive," << operation << ',' << result << ','
                << eventId << '\n';
            journal_.flush();
        }
    };

} // namespace

int main()
{
    if (!SetConsoleCtrlHandler(onConsoleControl, TRUE)) {
        cerr << "[Archive] SetConsoleCtrlHandler failed: "
            << GetLastError() << '\n';
        return 1;
    }

    ArchiveService service;
    if (!service.ready()) {
        SetConsoleCtrlHandler(onConsoleControl, FALSE);
        return 1;
    }

    cerr << "[Archive] PID " << GetCurrentProcessId()
        << " | pipe " << "\\.\\pipe\\EventHubArchive"
        << " | Ctrl+C to stop\n";

    service.run();

    service.shutdown();
    SetConsoleCtrlHandler(onConsoleControl, FALSE);
    return 0;
}