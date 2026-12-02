# 24 小时云上长稳原始数据

- 测试：1000 连接 × 1 msg/s × 24 小时
- 环境：阿里云 16C/32G × 2，同 VPC/AZ，Ubuntu 24.04
- 结果：**86,400,000 条消息 / 86,403,861,005 帧广播 / 0 失败**
- 延迟：P50 39.28ms / P90 84.84ms / P99 199.88ms / Max 1947.84ms
- 服务端：CPU 8.54/16 核，RSS 30–57MB，fd 稳定 1040
- 客户端：CPU 9.11/16 核；RSS 49.8→418MB（bench 累积 RTT 样本）

## 文件

| 文件 | 内容 |
|---|---|
| [`../BENCHMARK-24H-CLOUD.md`](../BENCHMARK-24H-CLOUD.md) | 完整 Markdown 报告 |
| `REPORT-3H.md` | 前 3 小时资源快照 |
| `24h-test-20261130-complete.zip` | 24h 服务端/客户端 metrics、pidstat、sar、bench 输出、3h 快照和报告 |

> `chat_history.log` 约 5.35GB，未放入仓库；核心压测日志已全部打包。
