# 生产部署清单（朋友内测）

目标链路：

```text
浏览器 --HTTPS/WSS--> Caddy/Nginx --HTTP/WS--> 127.0.0.1:8888
                                                   |
                                               Redis 127.0.0.1:6379
```

不要把 8888、6379 直接暴露到公网。单机、单实例部署。

---

## 1. 准备服务器

- Ubuntu 24.04 LTS
- 2 核 4G 起步（朋友内测足够；压测按 `docs/LOADTEST.md` 单独准备）
- 安全组只放行 22 / 80 / 443
- 一个域名（建议）；国内服务器绑定域名需要 ICP 备案

```bash
sudo apt update
sudo apt install -y build-essential cmake pkg-config libhiredis-dev redis-server
```

创建运行用户和目录：

```bash
sudo useradd --system --user-group --home /opt/chatroom --shell /usr/sbin/nologin chatroom
sudo mkdir -p /opt/chatroom
sudo chown chatroom:chatroom /opt/chatroom
```

把项目放到 `/opt/chatroom`（git clone 或 rsync 均可），然后构建：

```bash
cd /opt/chatroom
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j"$(nproc)"
cp build/server /opt/chatroom/server
sudo chown -R chatroom:chatroom /opt/chatroom
```

> `CMakeLists.txt` 会把 `web` 的绝对路径编进二进制。建议在服务器上构建；
> 如果只拷二进制，确保工作目录下有 `web/index.html`，代码有兜底路径。

检查动态库：

```bash
ldd /opt/chatroom/server | grep -E 'hiredis|not found'
```

---

## 2. Redis

```bash
sudo systemctl enable --now redis-server
redis-cli ping
sudo ss -ltnp | grep 6379
```

Redis 必须只监听 `127.0.0.1`。当前 `RedisClient` 不支持 AUTH，
所以不要给 Redis 设 `requirepass`；靠本机监听 + 防火墙隔离。

---

## 3. 环境变量

```bash
sudo install -m 600 deploy/chatroom.env.example /etc/chatroom.env
sudo nano /etc/chatroom.env
```

至少修改：

- `CHAT_ACCESS_CODE`：长随机串，例如 `openssl rand -base64 24`
- `CHAT_BIND=127.0.0.1`
- `CHAT_CLEAR_PRESENCE_ON_START=1`（单实例）
- `CHAT_RATE_LIMIT=30`

如果访问码留空，任何人都能登录；生产环境不要留空。

### 运行时更换访问码

前台终端启动时可以热更新，不用重启：

```text
setcode 新访问码
访问码：已启用
```

只对当前进程生效；已经登录的用户不会被踢下线，新登录使用新码。
systemd 没有 stdin，不能执行 `setcode`；改 `/etc/chatroom.env` 后重启服务：

```bash
sudo nano /etc/chatroom.env
sudo systemctl restart chatroom
```

---

## 4. systemd

```bash
sudo cp deploy/chatroom.service /etc/systemd/system/chatroom.service
sudo systemctl daemon-reload
sudo systemctl enable --now chatroom
sudo systemctl status chatroom
sudo journalctl -u chatroom -f
```

验证服务只监听本机：

```bash
ss -ltnp | grep 8888
curl -s http://127.0.0.1:8888/healthz
# {"ok":true,"online":0}
```

---

## 5. 反向代理与 HTTPS

### 方案 A：Caddy（推荐，最少配置）

安装 Caddy（官方 apt 源）后：

```bash
sudo cp deploy/Caddyfile /etc/caddy/Caddyfile
sudo nano /etc/caddy/Caddyfile     # 改域名
sudo systemctl reload caddy
```

Caddy 会自动申请证书并处理 WebSocket。

### 方案 B：Nginx + Certbot

```bash
sudo apt install -y nginx certbot python3-certbot-nginx

# 1) 先让 80 端口有一个可访问的 server 块，用于申请证书
sudo tee /etc/nginx/conf.d/chatroom-http.conf >/dev/null <<'EOF'
server {
    listen 80;
    server_name chat.example.com;
    location / { return 200 'ok'; }
}
EOF
sudo nginx -t && sudo systemctl reload nginx

# 2) 申请证书（certbot 会自动写入续期配置）
sudo certbot --nginx -d chat.example.com

# 3) 再换成仓库里的完整 HTTPS/WSS 配置
sudo cp deploy/nginx-chatroom.conf /etc/nginx/conf.d/chatroom.conf
sudo nano /etc/nginx/conf.d/chatroom.conf   # 改域名
sudo rm -f /etc/nginx/conf.d/chatroom-http.conf
sudo nginx -t && sudo systemctl reload nginx
sudo certbot renew --dry-run
```

Nginx 配置里已经带了：

- `/ws` 的 Upgrade/Connection 头
- 3600s 的 WebSocket 超时
- 每 IP 20 条连接、握手 5 次/秒的限制

---

## 6. 防火墙

```bash
sudo ufw allow 22/tcp
sudo ufw allow 80/tcp
sudo ufw allow 443/tcp
sudo ufw enable
sudo ufw status
```

云厂商安全组同样只开 22/80/443。8888 和 6379 不要开。

---

## 7. 日志轮转

```bash
sudo cp deploy/logrotate-chatroom /etc/logrotate.d/chatroom
sudo logrotate -d /etc/logrotate.d/chatroom   # dry-run
```

`chat_history.log` 在 `/opt/chatroom` 下，服务端用常开的 ofstream 追加，
所以配置里必须用 `copytruncate`。

---

## 8. 验证

1. 浏览器打开 `https://chat.example.com`，确认是 HTTPS。
2. 输入昵称 + 访问码，进入聊天。
3. DevTools -> Network -> WS，确认连接是 `wss://.../ws`。
4. 开两个浏览器/标签，确认在线人数随加入/退出变化。
5. `curl https://chat.example.com/healthz` 返回 `{"ok":true,"online":N}`。
6. 错误访问码应显示在登录框下方，而不是卡住按钮。

### 邀请链接（自动填访问码）

前端支持 `#code=` 自动填入：

```text
https://chat.example.com/#code=<访问码>
```

推荐先生成 URL 安全的随机串，这样链接里不用额外编码：

```bash
CODE=$(openssl rand -hex 16)
echo "CHAT_ACCESS_CODE=$CODE"        # 写进 /etc/chatroom.env
echo "https://chat.example.com/#code=$CODE"
```

- 服务端的 `CHAT_ACCESS_CODE` 必须和链接里的值一致。
- 链接里的访问码只是帮用户自动填框，服务端仍然会校验。
- `#` 后面的内容不会进 Nginx 访问日志；页面加载后会用 `history.replaceState` 从地址栏移除，
  并放进当前标签页的 `sessionStorage`，刷新仍可用，关闭标签页后清除。
- 不要把带访问码的链接发到公开群；它等同于房间口令。

---

## 9. 访问控制建议

- 最稳妥：Cloudflare Tunnel + Cloudflare Access（邮箱验证后才可访问）。
- 或者用本项目的 `CHAT_ACCESS_CODE`，把访问码私发给朋友。
- 不要把链接公开贴在群里；Nginx 的限流只能降低滥用，不是身份认证。

---

## 10. 更新与回滚

```bash
cd /opt/chatroom
git pull
cmake --build build -j"$(nproc)"
sudo install -m 755 build/server /opt/chatroom/server.new
sudo mv /opt/chatroom/server.new /opt/chatroom/server
sudo systemctl restart chatroom
```

浏览器 `Ctrl + F5` 强制刷新静态页（服务端只在启动时加载 `index.html`）。

---

## 11. 已知边界

- 单实例：`CHAT_CLEAR_PRESENCE_ON_START=1` 不能和多实例共用 Redis 时使用。
- Redis 故障时登录 fail-closed；已在线用户仍可聊天，但断线后可能无法重新登录。
- 群聊历史只保留内存最近 200 条，落盘日志会一直追加（靠 logrotate）。
- 没有真正的账号体系；昵称唯一性靠 Redis，访问控制靠访问码/反代。
