#include "ChatServer.h"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <poll.h>

#include <atomic>
#include <cctype>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iostream>
#include <iterator>
#include <sstream>
#include <string>
#include <thread>

#include "Connection.h"
#include "Json.h"
#include "RedisClient.h"
#include "ThreadPool.h"
#include "Util.h"
#include "WebSocket.h"

namespace {

std::atomic<bool> g_stop{false};

constexpr int64_t kIdleTimeoutMs = 120 * 1000;   // 120s 没有任何数据就断开
constexpr int64_t kPingIntervalMs = 30 * 1000;   // 30s 发一次 WS ping
constexpr size_t kMaxHistory = 200;              // 内存里保留的最近消息条数
constexpr size_t kMaxNameBytes = 48;             // UTF-8 下约 16 个汉字
constexpr size_t kMaxWsMessage = 8 * 1024;
constexpr int kPresenceTtlSec = 3600;  // Redis 在线昵称 TTL，由 sweepIdle 续期

// 多个 Reactor 线程都会打登录/下线日志，整行加锁避免行与行交错。
std::mutex g_logMtx;
void logLine(const std::string &line) {
    std::lock_guard<std::mutex> lock(g_logMtx);
    std::cout << line << std::endl;  // 立即 flush，journald/管道里能及时看到
}

std::string toLower(std::string s) {
    for (auto &c : s) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    return s;
}

std::string onlineKey(const std::string &name) { return "chat:online:" + name; }

bool validName(const std::string &n) {
    if (n.empty() || n.size() > kMaxNameBytes) return false;
    if (n.front() == ' ' || n.back() == ' ') return false;
    for (unsigned char c : n) {
        if (c < 0x20 || c == 0x7F) return false;  // 控制字符
        if (c == '"' || c == '\\' || c == '@' || c == '|') return false;
    }
    return true;
}

std::string trimAscii(std::string s) {
    auto isSpace = [](unsigned char c) {
        return c == ' ' || c == '\t' || c == '\r' || c == '\n';
    };
    while (!s.empty() && isSpace(static_cast<unsigned char>(s.front()))) s.erase(s.begin());
    while (!s.empty() && isSpace(static_cast<unsigned char>(s.back()))) s.pop_back();
    return s;
}

std::string readLineFromStdin() {
    std::string line;
    char c = 0;
    for (;;) {
        const ssize_t n = ::read(STDIN_FILENO, &c, 1);
        if (n == 0) break;
        if (n < 0) {
            if (errno == EINTR) continue;
            break;
        }
        if (c == '\n') break;
        if (c != '\r') line.push_back(c);
    }
    return trimAscii(line);
}

bool constantTimeEquals(const std::string &a, const std::string &b) {
    if (a.size() != b.size()) return false;
    unsigned char diff = 0;
    for (size_t i = 0; i < a.size(); ++i) {
        diff |= static_cast<unsigned char>(a[i]) ^ static_cast<unsigned char>(b[i]);
    }
    return diff == 0;
}

std::string httpResponse(int code, const char *reason, const std::string &type,
                         const std::string &body) {
    std::string s = "HTTP/1.1 " + std::to_string(code) + " " + reason + "\r\n";
    s += "Content-Type: " + type + "\r\n";
    s += "Content-Length: " + std::to_string(body.size()) + "\r\n";
    s += "X-Content-Type-Options: nosniff\r\n";
    s += "X-Frame-Options: DENY\r\n";
    s += "Referrer-Policy: no-referrer\r\n";
    s += "Cache-Control: no-store\r\n";
    s += "Connection: close\r\n\r\n";
    s += body;
    return s;
}

std::string errorJson(const std::string &text) {
    return "{\"type\":\"error\",\"text\":\"" + json::escape(text) + "\"}";
}

std::string sysJson(const std::string &text) {
    return "{\"type\":\"sys\",\"text\":\"" + json::escape(text) + "\"}";
}

std::string onlineJson(size_t count, uint64_t seq) {
    return "{\"type\":\"online\",\"count\":" + std::to_string(count) +
           ",\"seq\":" + std::to_string(seq) + "}";
}

size_t loopIndexOf(EventLoopThreadPool &pool, EventLoop *loop) {
    for (size_t i = 0; i < pool.size(); ++i) {
        if (pool.get(i) == loop) return i;
    }
    return 0;
}

}  // namespace

void requestStop() { g_stop.store(true, std::memory_order_relaxed); }

std::string HttpRequest::header(const std::string &name) const {
    const std::string needle = toLower(name) + ":";
    const std::string hay = toLower(headers);

    size_t pos = 0;
    while (pos < hay.size()) {
        size_t eol = hay.find("\r\n", pos);
        if (eol == std::string::npos) eol = hay.size();

        if (hay.compare(pos, needle.size(), needle) == 0) {
            size_t v = pos + needle.size();
            while (v < eol && (headers[v] == ' ' || headers[v] == '\t')) ++v;
            return headers.substr(v, eol - v);
        }
        pos = eol + 2;
    }
    return "";
}

ChatServer::ChatServer(int port, size_t ioThreads) : port_(port) {
    // 限流阈值可配置：默认 30 条/秒，压测时可用 CHAT_RATE_LIMIT=0 关闭
    if (const char *env = std::getenv("CHAT_RATE_LIMIT")) {
        const int v = std::atoi(env);
        if (v >= 0) g_rateLimitPerSec.store(v);  // 0 = 关闭限流
    }

    if (const char *env = std::getenv("CHAT_ACCESS_CODE")) accessCode_ = env;

    if (!accessCode_.empty()) {
        std::cout << "访问码：已启用" << std::endl;
    } else if (::isatty(STDIN_FILENO) &&
               ::tcgetpgrp(STDIN_FILENO) == ::getpgrp()) {
        // 仅前台终端交互；systemd/管道/后台任务不会卡在这里。
        std::cout << "设置访问码：" << std::endl;
        accessCode_ = readLineFromStdin();
        std::cout << (accessCode_.empty() ? "访问码：未启用" : "访问码：已启用") << std::endl;
    } else {
        std::cout << "访问码：未启用" << std::endl;
        std::cout << "[启动] 警告：未设置 CHAT_ACCESS_CODE，任何拿到地址的人都能登录\n";
    }

    if (!accessCode_.empty() &&
        (accessCode_.size() < 16 || accessCode_.find("change-me") != std::string::npos)) {
        std::cout << "[启动] 警告：访问码太短或仍是示例值，建议用 openssl rand -base64 24\n";
    }

    // 在线昵称续期间隔，默认 10 分钟；设为 0 可关闭（仅靠 TTL 自动过期）
    if (const char *env = std::getenv("CHAT_PRESENCE_REFRESH_SEC")) {
        const int v = std::atoi(env);
        if (v >= 0) presenceRefreshMs_ = static_cast<int64_t>(v) * 1000;
    }

    std::string bindAddr = "0.0.0.0";
    if (const char *env = std::getenv("CHAT_BIND")) bindAddr = env;

    listenFd_ = ::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (listenFd_ < 0) {
        std::cerr << "[启动] socket 失败: " << std::strerror(errno) << std::endl;
        std::abort();
    }

    int opt = 1;
    ::setsockopt(listenFd_, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(static_cast<uint16_t>(port_));
    if (::inet_pton(AF_INET, bindAddr.c_str(), &addr.sin_addr) != 1) {
        std::cerr << "[启动] CHAT_BIND 不是合法的 IPv4 地址: " << bindAddr << std::endl;
        std::abort();
    }

    if (::bind(listenFd_, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) < 0) {
        std::cerr << "[启动] bind " << bindAddr << ":" << port_ << " 失败: "
                  << std::strerror(errno) << std::endl;
        std::abort();
    }
    if (::listen(listenFd_, SOMAXCONN) < 0) {
        std::cerr << "[启动] listen 失败: " << std::strerror(errno) << std::endl;
        std::abort();
    }

    loadIndexHtml();

    if (ioThreads == 0) ioThreads = 1;
    ioPool_ = std::make_unique<EventLoopThreadPool>(ioThreads);
    ioPool_->start();
    connsByLoop_.resize(ioPool_->size());

    // 主 Reactor：只负责 accept
    mainLoop_ = std::make_unique<EventLoop>();
    mainLoop_->addFd(listenFd_, EPOLLIN, [this](uint32_t) { acceptAll(); });

    redis_ = std::make_unique<RedisClient>("127.0.0.1", 6379);
    if (!redis_->start()) {
        std::cerr << "[启动] Redis 不可用，登录请求会被拒绝（fail-closed）" << std::endl;
    }

    // 只有一个消费者，专门做磁盘这种阻塞操作，绝不占用 Reactor 线程
    diskPool_ = std::make_unique<ThreadPool>(1);

    // 给每个从 Reactor 挂上定时任务（必须在它自己的线程里设置）
    for (size_t i = 0; i < ioPool_->size(); ++i) {
        EventLoop *loop = ioPool_->get(i);
        loop->runInLoop([this, loop, i] {
            loop->setTickCallback([this, i] { sweepIdle(i); });
        });
    }

    std::cout << "==============================================\n"
              << " 服务已启动\n"
              << "   监听地址  : " << bindAddr << ":" << port_ << "\n"
              << "   IO 线程数 : " << ioPool_->size() << "（主从 Reactor）\n"
              << "==============================================\n"
              << std::endl;

    // 前台终端可以热更新访问码；systemd/管道没有 TTY，不会启动控制台。
    if (::isatty(STDIN_FILENO) && ::tcgetpgrp(STDIN_FILENO) == ::getpgrp()) {
        consoleThread_ = std::thread([this] { consoleLoop(); });
        std::cout << "[提示] 输入 help 查看访问码管理命令" << std::endl;
    }
}

ChatServer::~ChatServer() {
    consoleStop_.store(true, std::memory_order_relaxed);
    if (consoleThread_.joinable()) consoleThread_.join();
    if (mainLoop_) mainLoop_->stop();
    if (ioPool_) ioPool_->stop();
    releaseAllPresence();
    if (redis_) redis_->stop();
    diskPool_.reset();
    if (listenFd_ >= 0) ::close(listenFd_);
}

void ChatServer::run() {
    mainLoop_->setTickCallback([this] {
        if (g_stop.load(std::memory_order_relaxed)) mainLoop_->stop();
    });

    mainLoop_->loop();

    std::cout << "[主线程] 事件循环退出，正在关闭 IO 线程…" << std::endl;
    ioPool_->stop();
    std::cout << "[主线程] 已全部关闭" << std::endl;
}

void ChatServer::stop() {
    if (mainLoop_) mainLoop_->stop();
}

void ChatServer::loadIndexHtml() {
    std::vector<std::string> candidates;
#ifdef SERVER_WEB_ROOT
    candidates.emplace_back(std::string(SERVER_WEB_ROOT) + "/index.html");
#endif
    candidates.emplace_back("web/index.html");
    candidates.emplace_back("../web/index.html");

    for (const auto &path : candidates) {
        std::ifstream file(path, std::ios::binary);
        if (!file) continue;
        std::string content((std::istreambuf_iterator<char>(file)),
                            std::istreambuf_iterator<char>());
        if (content.empty()) continue;
        indexHtml_ = std::move(content);
        std::cout << "[静态] 已加载 " << path << " (" << indexHtml_.size() << " bytes)\n";
        return;
    }
    std::cerr << "[静态] 警告：未找到 web/index.html\n";
}

// ---------------- accept（主 Reactor） ----------------

void ChatServer::acceptAll() {
    for (;;) {
        sockaddr_in addr{};
        socklen_t len = sizeof(addr);
        const int fd = ::accept4(listenFd_, reinterpret_cast<sockaddr *>(&addr), &len,
                                 SOCK_NONBLOCK | SOCK_CLOEXEC);
        if (fd < 0) {
            if (errno == EINTR) continue;
            if (errno == EAGAIN || errno == EWOULDBLOCK) break;
            if (errno == EMFILE || errno == ENFILE) {
                // fd 耗尽：accept 会一直就绪，必须退让一下，否则 CPU 空转 100%
                std::cerr << "[Accept] 文件描述符耗尽，暂停 50ms" << std::endl;
                ::usleep(50 * 1000);
                break;
            }
            break;
        }

        int one = 1;
        ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
        ::setsockopt(fd, SOL_SOCKET, SO_KEEPALIVE, &one, sizeof(one));

        char ip[INET_ADDRSTRLEN] = {0};
        ::inet_ntop(AF_INET, &addr.sin_addr, ip, sizeof(ip));
        const int port = ntohs(addr.sin_port);

        EventLoop *sub = ioPool_->next();
        if (sub == nullptr) {
            ::close(fd);
            continue;
        }
        const size_t idx = loopIndexOf(*ioPool_, sub);

        // 连接对象的构造、注册、epoll 添加，全部放到目标 Reactor 线程里做。
        // 这样从 Connection 诞生的第一行起，就满足“只被一个线程访问”。
        sub->runInLoop([this, sub, idx, fd, ipStr = std::string(ip), port]() {
            auto conn = std::make_shared<Connection>(sub, fd, ipStr, port, idx, this);
            connsByLoop_[idx][fd] = conn;
            conn->established();
        });
    }
}

// ---------------- 定时任务（在各自 Reactor 线程内执行） ----------------

void ChatServer::sweepIdle(size_t loopIdx) {
    if (loopIdx >= connsByLoop_.size()) return;

    auto &table = connsByLoop_[loopIdx];
    const int64_t now = nowMs();

    std::vector<ConnectionPtr> dying;
    for (auto &kv : table) {
        const ConnectionPtr &conn = kv.second;
        if (!conn || conn->state() == Connection::State::Closed) continue;

        if (now - conn->lastActive() > kIdleTimeoutMs) {
            dying.push_back(conn);
            continue;
        }
        if (conn->state() == Connection::State::WebSocket &&
            now - conn->lastPing() > kPingIntervalMs) {
            conn->sendPing();
            conn->setLastPing(now);
        }
        // 长连接超过 TTL 时续期，避免昵称被后来的人抢走
        if (conn->loggedIn() && presenceRefreshMs_ > 0 &&
            now - conn->lastPresenceRefresh() >= presenceRefreshMs_) {
            redis_->command(
                {"EXPIRE", onlineKey(conn->user()), std::to_string(kPresenceTtlSec)},
                nullptr, nullptr);
            conn->setLastPresenceRefresh(now);
        }
    }
    for (auto &conn : dying) conn->close();
}

// ---------------- HTTP ----------------

void ChatServer::onHttpRequest(const ConnectionPtr &conn, const HttpRequest &req) {
    if (req.method == "GET" && (req.path == "/" || req.path == "/index.html")) {
        if (indexHtml_.empty()) {
            conn->send(httpResponse(503, "Service Unavailable", "text/plain; charset=utf-8",
                                    "web/index.html 未找到"));
            return;
        }
        conn->send(httpResponse(200, "OK", "text/html; charset=utf-8", indexHtml_));
        return;
    }

    if (req.method == "GET" && req.path == "/healthz") {
        const std::string body =
            "{\"ok\":true,\"online\":" + std::to_string(onlineCount()) + "}";
        conn->send(httpResponse(200, "OK", "application/json; charset=utf-8", body));
        return;
    }

    if (req.method == "GET" && req.path == "/ws") {
        const std::string key = req.header("sec-websocket-key");
        const std::string upgrade = req.header("upgrade");
        if (key.empty() || toLower(upgrade) != "websocket") {
            conn->send(httpResponse(400, "Bad Request", "text/plain",
                                    "not a websocket handshake"));
            return;
        }

        std::string resp = "HTTP/1.1 101 Switching Protocols\r\n";
        resp += "Upgrade: websocket\r\n";
        resp += "Connection: Upgrade\r\n";
        resp += "Sec-WebSocket-Accept: " + ws::acceptKey(key) + "\r\n\r\n";
        conn->send(resp);
        conn->switchToWebSocket();
        return;
    }

    if (req.path == "/favicon.ico") {
        conn->send("HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n");
        return;
    }

    conn->send(httpResponse(404, "Not Found", "text/plain; charset=utf-8", "not found"));
}

// ---------------- WebSocket 业务 ----------------

void ChatServer::onWsText(const ConnectionPtr &conn, const std::string &text) {
    if (text.size() > kMaxWsMessage) {
        conn->send(errorJson("消息太长"));
        return;
    }
    if (!conn->allowMessage(nowMs())) {
        conn->send(errorJson("发送太快了，休息一下"));
        return;
    }

    std::string type;
    if (!json::getString(text, "type", type)) {
        conn->send(errorJson("非法报文"));
        return;
    }

    if (type == "login") {
        if (conn->loggedIn()) {
            conn->send(errorJson("你已经登录了"));
            return;
        }
        std::string name;
        if (!json::getString(text, "name", name) || !validName(name)) {
            conn->send(errorJson("昵称不合法（1-48 字节，不能含控制字符、@ | \\ \"）"));
            return;
        }
        const std::string expectedCode = accessCodeSnapshot();
        if (!expectedCode.empty()) {
            std::string code;
            if (!json::getString(text, "code", code) ||
                !constantTimeEquals(code, expectedCode)) {
                conn->send(errorJson("访问码不正确"));
                return;
            }
        }
        doLogin(conn, name);
        return;
    }

    if (type == "msg") {
        if (!conn->loggedIn()) {
            conn->send(errorJson("请先登录"));
            return;
        }
        std::string body;
        if (!json::getString(text, "text", body)) {
            conn->send(errorJson("缺少 text 字段"));
            return;
        }
        if (body.empty()) return;
        handleChat(conn, body);
        return;
    }

    if (type == "ping") {
        conn->send("{\"type\":\"pong\"}");
        return;
    }

    conn->send(errorJson("未知报文类型"));
}

void ChatServer::doLogin(const ConnectionPtr &conn, const std::string &name) {
    // 先查本机在线表：即使 Redis 重启导致 chat:online:* 全丢，
    // 也不能让两个人用同一个昵称同时在线。
    bool nameOccupied = false;
    {
        std::lock_guard<std::mutex> lock(userMtx_);
        auto it = users_.find(name);
        if (it != users_.end()) {
            auto current = it->second.lock();
            if (current && current->state() != Connection::State::Closed) {
                nameOccupied = true;
            }
        }
    }
    if (nameOccupied) {
        conn->send(errorJson("昵称已被占用，换一个吧"));
        return;
    }

    // 用 SET NX EX 抢占昵称（TTL 由 sweepIdle 定期续期）：
    //   +OK   -> 抢到
    //   nil   -> 已有人在线
    //   !ok   -> Redis 不可用，拒绝登录（fail-closed，绝不放过未鉴权用户）
    redis_->command({"SET", onlineKey(name), "1", "NX", "EX", std::to_string(kPresenceTtlSec)},
                    conn->loop(),
                    [this, conn, name](const RedisReply &reply) {
                        if (conn->state() == Connection::State::Closed) {
                            // 刚抢到昵称但连接已经断了：把 key 还回去，避免昵称被锁 1 小时
                            if (reply.ok && !reply.nil) {
                                redis_->command({"DEL", onlineKey(name)}, nullptr, nullptr);
                            }
                            return;
                        }

                        if (!reply.ok) {
                            conn->send(errorJson("鉴权服务暂不可用，请稍后重试"));
                            return;
                        }
                        if (reply.nil) {
                            conn->send(errorJson("昵称已被占用，换一个吧"));
                            return;
                        }
                        finishLogin(conn, name);
                    });
}

void ChatServer::finishLogin(const ConnectionPtr &conn, const std::string &name) {
    conn->setUser(name);
    conn->setLastPresenceRefresh(nowMs());

    size_t count = 0;
    uint64_t seq = 0;
    {
        std::lock_guard<std::mutex> lock(userMtx_);
        users_[name] = conn;
        count = users_.size();
        seq = ++onlineSeq_;
    }

    std::string ok = "{\"type\":\"login_ok\",\"name\":\"" + json::escape(name) +
                     "\",\"online\":" + std::to_string(count) +
                     ",\"seq\":" + std::to_string(seq) + "}";
    conn->send(ok);
    sendHistory(conn);
    broadcast(sysJson(name + " 加入了聊天室"));
    // 有人进来：把最新人数推给所有在线用户（含刚登录的这条连接）
    broadcast(onlineJson(count, seq));

    logLine("[登录] " + name + " fd=" + std::to_string(conn->fd()) +
            " 在线=" + std::to_string(count));
}

void ChatServer::handleChat(const ConnectionPtr &conn, const std::string &text) {
    const std::string from = conn->user();

    // 私聊：@昵称 内容
    if (text.front() == '@') {
        const size_t sp = text.find(' ');
        if (sp == std::string::npos || sp <= 1) {
            conn->send(errorJson("私聊格式：@昵称 内容"));
            return;
        }
        const std::string to = text.substr(1, sp - 1);
        std::string content = text.substr(sp + 1);
        while (!content.empty() && (content.front() == ' ' || content.front() == '\t')) {
            content.erase(content.begin());
        }
        if (content.empty()) {
            conn->send(errorJson("私聊内容不能为空"));
            return;
        }
        if (to == from) {
            conn->send(errorJson("不能私聊自己"));
            return;
        }

        ConnectionPtr target;
        {
            std::lock_guard<std::mutex> lock(userMtx_);
            auto it = users_.find(to);
            if (it != users_.end()) target = it->second.lock();
        }
        if (!target || target->state() == Connection::State::Closed) {
            conn->send(errorJson("对方不在线"));
            return;
        }

        const std::string payload = buildMessageJson(from, content, true);
        target->postSend(payload);
        conn->postSend(payload);  // 回显给发送方，刷新后也能从服务端恢复
        return;
    }

    // 群聊
    const std::string payload = buildMessageJson(from, text, false);
    appendHistory(from, text);
    broadcast(payload);
}

std::string ChatServer::buildMessageJson(const std::string &from, const std::string &text,
                                         bool pm) const {
    std::string s = "{\"type\":\"msg\",\"from\":\"";
    s += json::escape(from);
    s += "\",\"text\":\"";
    s += json::escape(text);
    s += "\",\"ts\":";
    s += std::to_string(nowMs());
    if (pm) s += ",\"pm\":true";
    s += "}";
    return s;
}

void ChatServer::appendHistory(const std::string &from, const std::string &text) {
    const std::string fragment = buildMessageJson(from, text, false);

    {
        std::lock_guard<std::mutex> lock(historyMtx_);
        history_.push_back(fragment);
        while (history_.size() > kMaxHistory) history_.pop_front();
    }

    // 落盘是阻塞 IO，交给线程池，Reactor 线程一步都不等
    diskPool_->enqueue([fragment]() {
        static thread_local std::ofstream ofs("chat_history.log", std::ios::app);
        if (ofs) ofs << fragment << '\n';
    });
}

void ChatServer::sendHistory(const ConnectionPtr &conn) {
    std::string out = "{\"type\":\"history\",\"msgs\":[";
    {
        std::lock_guard<std::mutex> lock(historyMtx_);
        bool first = true;
        for (const auto &item : history_) {
            if (!first) out += ',';
            out += item;
            first = false;
        }
    }
    out += "]}";
    conn->send(out);
}

void ChatServer::broadcast(const std::string &payload) {
    // 关键优化：不要「每条连接投递一次」。
    // 那样一条消息会产生 N 次跨线程任务 + N 次 eventfd 唤醒，
    // 广播扇出到几百人时，跨 Reactor 的投递开销本身就成了瓶颈。
    //
    // 现在按 Reactor 分桶：一条消息对每个从 Reactor 只投递一个任务，
    // 任务里再顺序发给该 Reactor 名下的所有连接。
    std::vector<std::vector<ConnectionPtr>> byLoop(ioPool_->size());
    {
        std::lock_guard<std::mutex> lock(userMtx_);
        for (auto &kv : users_) {
            if (auto conn = kv.second.lock()) {
                const size_t idx = conn->loopIndex();
                if (idx < byLoop.size()) byLoop[idx].push_back(std::move(conn));
            }
        }
    }

    for (size_t i = 0; i < byLoop.size(); ++i) {
        if (byLoop[i].empty()) continue;
        ioPool_->get(i)->runInLoop(
            [conns = std::move(byLoop[i]), payload]() {
                for (auto &conn : conns) conn->send(payload);
            });
    }
}

size_t ChatServer::onlineCount() const {
    std::lock_guard<std::mutex> lock(userMtx_);
    return users_.size();
}

void ChatServer::onDisconnected(const ConnectionPtr &conn, int fd) {
    const size_t idx = conn->loopIndex();
    if (idx < connsByLoop_.size()) {
        connsByLoop_[idx].erase(fd);
    }

    if (!conn->loggedIn()) return;

    const std::string name = conn->user();
    bool removed = false;
    size_t count = 0;
    uint64_t seq = 0;
    {
        std::lock_guard<std::mutex> lock(userMtx_);
        auto it = users_.find(name);
        if (it != users_.end()) {
            auto current = it->second.lock();
            if (!current || current.get() == conn.get()) {
                users_.erase(it);
                removed = true;
                count = users_.size();
                seq = ++onlineSeq_;
            }
        }
    }
    if (!removed) return;

    // 释放昵称占用（fire-and-forget，不需要回调）
    redis_->command({"DEL", onlineKey(name)}, nullptr, nullptr);
    broadcast(sysJson(name + " 离开了聊天室"));
    // 有人退出：同样把最新人数推给剩下的人
    broadcast(onlineJson(count, seq));
    logLine("[下线] " + name + " 在线=" + std::to_string(count));
}

void ChatServer::releaseAllPresence() {
    if (!redis_) return;

    std::vector<std::string> names;
    {
        std::lock_guard<std::mutex> lock(userMtx_);
        for (const auto &kv : users_) names.push_back(kv.first);
    }
    for (const auto &name : names) {
        redis_->command({"DEL", onlineKey(name)}, nullptr, nullptr);
    }
    if (!names.empty()) {
        std::cout << "[退出] 释放 " << names.size() << " 个在线昵称" << std::endl;
    }
}

std::string ChatServer::accessCodeSnapshot() const {
    std::lock_guard<std::mutex> lock(accessCodeMtx_);
    return accessCode_;
}

void ChatServer::setAccessCode(const std::string &code) {
    {
        std::lock_guard<std::mutex> lock(accessCodeMtx_);
        accessCode_ = code;
    }

    if (code.empty()) {
        logLine("访问码：未启用");
        return;
    }

    logLine("访问码：已启用");
    if (code.size() < 16 || code.find("change-me") != std::string::npos) {
        logLine("[提示] 访问码太短或仍是示例值，建议用 openssl rand -base64 24");
    }
    logLine("[提示] 仅当前进程生效；已在线用户保持连接，新登录使用新访问码");
}

void ChatServer::handleConsoleLine(const std::string &line) {
    if (line.empty()) return;

    std::istringstream iss(line);
    std::string cmd;
    iss >> cmd;

    if (cmd == "setcode" || cmd == "code") {
        std::string code;
        std::getline(iss, code);
        setAccessCode(trimAscii(code));
        return;
    }

    if (cmd == "disablecode") {
        setAccessCode("");
        return;
    }

    if (cmd == "help") {
        logLine("命令：\n"
                "  setcode <新访问码>   立即更换访问码（不填则关闭）\n"
                "  disablecode          关闭访问码\n"
                "  help                 显示帮助");
        return;
    }

    logLine("未知命令，输入 help 查看用法");
}

void ChatServer::consoleLoop() {
    std::string pending;
    char buf[512];

    while (!consoleStop_.load(std::memory_order_relaxed)) {
        pollfd pfd{STDIN_FILENO, POLLIN, 0};
        const int r = ::poll(&pfd, 1, 500);
        if (r < 0) {
            if (errno == EINTR) continue;
            break;
        }
        if (r == 0) continue;

        const ssize_t n = ::read(STDIN_FILENO, buf, sizeof(buf));
        if (n < 0) {
            if (errno == EINTR) continue;
            break;
        }
        if (n == 0) break;

        pending.append(buf, static_cast<size_t>(n));
        size_t pos = 0;
        while ((pos = pending.find('\n')) != std::string::npos) {
            const std::string line = trimAscii(pending.substr(0, pos));
            pending.erase(0, pos + 1);
            handleConsoleLine(line);
        }
    }

    const std::string tail = trimAscii(pending);
    if (!tail.empty()) handleConsoleLine(tail);
}
