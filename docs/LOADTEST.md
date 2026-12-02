# 压测指南

> 适用版本：主从 Reactor + WebSocket + 在线人数广播。
> 压测客户端在 `tools/bench.cpp`，支持 `BENCH_HOST` / `BENCH_ACCESS_CODE`。

## 1. 原则

- **压测机和被测机分开**，不要让客户端和服务端抢 CPU。
- 不要压朋友正在用的生产实例；另起一台同配置的 staging。
- 先直连服务端测，再单独测 Caddy/Nginx + TLS 链路。
- README 里的 WSL2 同机数据只用于横向比较，不是生产容量。

## 2. 构建

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j"$(nproc)"
```

## 3. 启动被测服务

```bash
# 仅压测环境：允许压测机访问；生产用 CHAT_BIND=127.0.0.1
export CHAT_BIND=0.0.0.0
export CHAT_ACCESS_CODE=test-secret
export CHAT_RATE_LIMIT=30          # 生产默认；压饱和时再设 0
export CHAT_CLEAR_PRESENCE_ON_START=1
export CHAT_PRESENCE_REFRESH_SEC=600

./build/server 8888 4
```

安全组只允许压测机 IP 访问 8888；压测结束恢复 `CHAT_BIND=127.0.0.1`。

## 4. 压测机准备

```bash
ulimit -n 200000

# 只清理压测昵称，避免影响真实用户
redis-cli --scan --pattern 'chat:online:bench*' | xargs -r redis-cli del
```

压测客户端：

```bash
# 本机
./build/bench 8888 200 10 20 4

# 远程服务端（BENCH_HOST 支持 IP 或域名）
BENCH_HOST=10.0.0.12 \
BENCH_ACCESS_CODE=test-secret \
./build/bench 8888 200 10 20 4

# 不限速压到饱和（服务端也要 CHAT_RATE_LIMIT=0）
BENCH_HOST=10.0.0.12 BENCH_ACCESS_CODE=test-secret \
./build/bench 8888 200 10 0 4
```

参数：

```text
<port> <conns> <seconds> [per_conn_rate] [client_threads]
```

- `per_conn_rate`：每条连接每秒发多少条；0 = 客户端不限速。
- `client_threads`：默认 2；连接数大时建议 4–8，观察客户端 CPU 是否成为瓶颈。
- 客户端连的是 `BENCH_HOST`，握手 `Host` 也用这个值。
- `bench` 只支持明文 `ws://`：可以直连服务端，或连 Nginx 的明文端口；
  测 `wss://` 请用第 7 节的 k6/Artillery。
- 如果通过 Nginx 压测：`deploy/nginx-chatroom.conf` 默认每 IP 20 条连接、
  握手 5 次/秒，200 条连接会被它挡住。staging 压测时要临时放宽
  `limit_conn` / `limit_req`（或对压测机 IP 单独放行），生产环境不要放宽。

## 5. 建议的测试矩阵

| 场景 | 连接数 | 每连接速率 | 时长 | 目的 |
| --- | ---: | ---: | ---: | --- |
| 冒烟 | 10 | 1 msg/s | 60s | 登录/广播/断开正常 |
| 基线 | 200 | 20 msg/s | 5–10 min | 对照 README P50/P99 |
| 容量 | 500 / 1000 / 2000 | 1–5 msg/s | 各 5 min | 找拐点、RSS、fd |
| 广播扇出 | 200 / 500 / 1000 | 1 msg/s | 5 min | frames/s 与延迟 |
| 长稳 | 500 | 1 msg/s | 2–24h | 内存/fd 泄漏 |
| 连接抖动 | 50–200 | 反复连断 | 5 min | 昵称清理、残留 key |
| 故障 | 200 | 20 msg/s | — | 停/启 Redis、重启 server、断网 |

## 6. 指标

每个场景记录：

- P50 / P90 / P99 / Max RTT
- 成功 msg/s、广播 frames/s、失败连接数
- 服务端 CPU 核数、RSS、fd 数
- Redis CPU、内存、`chat:online:*` 数量
- 网络 RX/TX

采集：

```bash
PID=$(pgrep -f '/opt/chatroom/server')
pidstat -p "$PID" 1
grep VmRSS /proc/"$PID"/status
ss -s
redis-cli info stats
sar -n DEV 1
```

## 7. 通过反向代理/TLS 压测

`bench` 不支持 TLS。要测 `wss://`，用 k6、Artillery 或 websocat：

```js
// k6 示例（需要 k6 的 websocket 支持）
import ws from 'k6/ws';
export default function () {
  const url = 'wss://chat.example.com/ws';
  const res = ws.connect(url, {}, (socket) => {
    socket.on('open', () => socket.send(JSON.stringify({
      type: 'login', name: `k6-${__VU}`, code: __ENV.CHAT_ACCESS_CODE
    })));
    socket.setTimeout(() => socket.close(), 10000);
  });
  if (res.status !== 101) throw new Error(`status ${res.status}`);
}
```

分别记录：

- 直连 `127.0.0.1:8888`：服务端原始能力
- 经过 Nginx/Caddy：TLS + 代理开销
- 两者差值就是反代链路成本

## 8. 压测后恢复

```bash
# 停压测实例，恢复生产配置
export CHAT_BIND=127.0.0.1
redis-cli --scan --pattern 'chat:online:bench*' | xargs -r redis-cli del
```

确认 `chat:online:*` 为空、端口只监听 127.0.0.1，再启动生产实例。

> 压测刚结束时 `chat:online:*` 可能还有少量 key：断线清理的 `DEL` 是异步的，
> 等 1–2 秒再看。若一直不消失，检查 Redis 和 server 日志。
