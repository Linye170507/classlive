# ClassLive 网络实验报告（自动生成）

生成时间：2026-11-28 16:22:32 · 环境：loopback 127.0.0.1

## 1. TCP 三次握手往返时延

| 轮次 | min ms | avg ms | p99 ms |
|---|---|---|---|
| 20 | 0.282 | 12.755 | 29.911 |

`create_connection` 返回时内核已完成三次握手，因此该值近似一次 RTT。

## 2. 字节流分帧与半包重组

| 帧字节数 | recv 次数 | 重组成功 | 解码 qid |
|---|---|---|---|
| 104 | 36 | True | Q1 |

服务端逐字节（每 8 字节 sleep 1ms）发送，客户端把多次 `recv` 拼进缓冲区后
按 4 字节长度前缀切帧。这证明**消息边界必须由应用层协议定义**，不能依赖单次 recv。

## 3. Nagle 与 TCP_NODELAY

| 设置 | avg ms | p99 ms |
|---|---|---|
| TCP_NODELAY=1 | 0.0708 | 0.2757 |
| TCP_NODELAY=0 | 0.045 | 0.1872 |

回环链路没有真实 RTT，Nagle 的「等待 ACK」效应不明显；在真实局域网/跨机场景
应重新测量，才能看到小包合并与延迟 ACK 的叠加。

## 4. 吞吐与消息大小

| 帧大小 KB | 轮次 | 耗时 s | 吞吐 MB/s | 平均 RTT ms |
|---|---|---|---|---|
| 1.0 | 300 | 0.014 | 40.8 | 0.047 |
| 8.0 | 300 | 0.02 | 230.9 | 0.068 |
| 64.0 | 128 | 0.014 | 1167.8 | 0.107 |

回显路径同时包含发送与接收，因此「吞吐」按双向字节数计算。

## 5. 与抓包工具对照（可选）

应用层数字只能说明「多快」，要证明「为什么」，建议同时抓包：

```powershell
# 方式 A：Wireshark 过滤 loopback（Windows 需 Npcap 勾选 Loopback）
#   tcp.port == 9000

# 方式 B：Windows 内置 pktmon（管理员 PowerShell）
pktmon start --capture --pkt-size 128 --comp nics
# 复现一次发题 + 提交后：
pktmon stop
pktmon etl2pcap PktMon.etl -o classlive.pcapng
```

对照观察点：
1. 三次握手：SYN / SYN,ACK / ACK 各一帧；
2. 帧边界：一个 4 字节长度前缀 + JSON 体是否落在同一个 TCP 段，取决于 Nagle 与发送时机；
3. 延迟 ACK：对端是否把 ACK 与下一段数据捎带（40ms 级延迟的来源）；
4. 四次挥手：FIN/ACK 与 `Connection.close()` 的时序。