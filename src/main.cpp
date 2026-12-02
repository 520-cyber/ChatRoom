#include <csignal>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <string>
#include <sys/time.h>

#include <hiredis/hiredis.h>

#include "ChatServer.h"

namespace {

void onSignal(int) {
    // 只做一个原子置位，真正的关闭动作在主循环的定时器里完成
    requestStop();
}

int parsePositive(const char *s, int fallback) {
    try {
        const int v = std::stoi(s);
        return v > 0 ? v : fallback;
    } catch (...) {
        return fallback;
    }
}

bool envEnabled(const char *name) {
    const char *v = std::getenv(name);
    if (v == nullptr) return false;
    const std::string s(v);
    return s == "1" || s == "true" || s == "TRUE" || s == "yes" || s == "YES";
}

// 只在单实例部署、确认 Redis 里没有别的实例在用 chat:online:* 时启用。
// 用 SCAN 而不是 KEYS，避免启动时阻塞 Redis。
void clearPresenceOnStart() {
    if (!envEnabled("CHAT_CLEAR_PRESENCE_ON_START")) return;

    timeval tv{2, 0};
    redisContext *ctx = redisConnectWithTimeout("127.0.0.1", 6379, tv);
    if (ctx == nullptr || ctx->err) {
        std::cerr << "[启动] 清理在线昵称失败，Redis 不可用: "
                  << (ctx ? ctx->errstr : "分配 context 失败") << std::endl;
        if (ctx != nullptr) redisFree(ctx);
        return;
    }
    redisSetTimeout(ctx, tv);

    const char *script =
        "local cursor='0' local n=0 "
        "repeat "
        "local r=redis.call('scan',cursor,'match','chat:online:*','count',1000) "
        "cursor=r[1] "
        "for _,k in ipairs(r[2]) do n=n+redis.call('del',k) end "
        "until cursor=='0' "
        "return n";
    const char *argv[] = {"EVAL", script, "0"};
    const size_t argvlen[] = {4, std::strlen(script), 1};
    redisReply *reply = static_cast<redisReply *>(redisCommandArgv(ctx, 3, argv, argvlen));
    if (reply != nullptr && reply->type == REDIS_REPLY_INTEGER) {
        std::cout << "[启动] 清理残留在线昵称: " << reply->integer << " 个" << std::endl;
    } else {
        std::cerr << "[启动] 清理在线昵称失败";
        if (reply != nullptr && reply->str != nullptr) std::cerr << ": " << reply->str;
        std::cerr << std::endl;
    }
    if (reply != nullptr) freeReplyObject(reply);
    redisFree(ctx);
}

}  // namespace

int main(int argc, char **argv) {
    std::signal(SIGPIPE, SIG_IGN);
    std::signal(SIGINT, onSignal);
    std::signal(SIGTERM, onSignal);

    int port = 8888;
    int ioThreads = 2;
    if (argc > 1) port = parsePositive(argv[1], 8888);
    if (argc > 2) ioThreads = parsePositive(argv[2], 2);

    clearPresenceOnStart();

    try {
        ChatServer server(port, static_cast<size_t>(ioThreads));
        server.run();
    } catch (const std::exception &e) {
        std::cerr << "[致命] " << e.what() << std::endl;
        return 1;
    }
    return 0;
}
