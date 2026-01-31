# bRPC RDMA退化为TCP分析

## 目录

1. [概述](#1-概述)
2. [退化场景详解](#2-退化场景详解)
3. [源码定位](#3-源码定位)
4. [退化检测与规避](#4-退化检测与规避)
5. [最佳实践](#5-最佳实践)

---

## 1. 概述

### 1.1 RDMA连接建立流程

bRPC的RDMA实现采用**TCP握手前置**的方式建立连接。即先建立TCP连接，通过TCP交换RDMA握手信息（GID、QPN等参数），然后建立RDMA连接进行数据传输。**如果RDMA握手失败，连接会退化为TCP进行数据传输**。

### 1.2 退化流程图

```mermaid
graph TB
    subgraph "**RDMA连接建立与退化流程**"
        A[**TCP连接建立**]
        B{**IsRdmaAvailable?**}
        C[**分配RDMA资源<br/>CQ/QP**]
        D{**资源分配成功?**}
        E[**发送Hello消息<br/>MAGIC+参数**]
        F{**对端支持RDMA?<br/>Magic匹配?**}
        G{**参数协商成功?**}
        H[**QP状态转换<br/>RESET→INIT→RTR→RTS**]
        I{**QP建立成功?**}
        J[**发送/接收ACK**]
        K{**双方确认RDMA OK?**}
        L[**RDMA连接建立<br/>状态=ESTABLISHED**]
        M[**退化为TCP<br/>状态=FALLBACK_TCP**]
    end
    
    A --> B
    B -->|**是**| C
    B -->|**否**| M
    C --> D
    D -->|**成功**| E
    D -->|**失败**| M
    E --> F
    F -->|**是**| G
    F -->|**否**| M
    G -->|**成功**| H
    G -->|**失败**| M
    H --> I
    I -->|**成功**| J
    I -->|**失败**| M
    J --> K
    K -->|**是**| L
    K -->|**否**| M
    
    style A fill:#e1f5ff,stroke:#333,stroke-width:2px,color:#000
    style B fill:#fff3e1,stroke:#333,stroke-width:2px,color:#000
    style C fill:#e1ffe1,stroke:#333,stroke-width:2px,color:#000
    style D fill:#fff3e1,stroke:#333,stroke-width:2px,color:#000
    style E fill:#f5e1ff,stroke:#333,stroke-width:2px,color:#000
    style F fill:#fff3e1,stroke:#333,stroke-width:2px,color:#000
    style G fill:#fff3e1,stroke:#333,stroke-width:2px,color:#000
    style H fill:#fffacd,stroke:#333,stroke-width:2px,color:#000
    style I fill:#fff3e1,stroke:#333,stroke-width:2px,color:#000
    style J fill:#e8e1ff,stroke:#333,stroke-width:2px,color:#000
    style K fill:#fff3e1,stroke:#333,stroke-width:2px,color:#000
    style L fill:#d7ffd7,stroke:#333,stroke-width:2px,color:#000
    style M fill:#ffd7d7,stroke:#333,stroke-width:2px,color:#000
```

---

## 2. 退化场景详解

### 2.1 退化场景总览

| **场景编号** | **退化场景** | **触发条件** | **发生阶段** | **检测方式** |
|-------------|-------------|-------------|-------------|-------------|
| 1 | RDMA全局不可用 | `IsRdmaAvailable()` 返回false | 握手开始前 | 日志/内置服务 |
| 2 | RDMA资源分配失败 | `AllocateResources()` 返回-1 | 握手阶段 | 日志 |
| 3 | 对端不支持RDMA | Magic字符串"RDMA"不匹配 | 握手阶段 | 日志 |
| 4 | Hello参数协商失败 | 版本/参数不兼容 | 握手阶段 | 日志 |
| 5 | QP状态转换失败 | `BringUpQp()` 返回-1 | 握手阶段 | 日志 |
| 6 | 对端ACK确认失败 | ACK消息无RDMA_OK标志 | 握手阶段 | 日志 |
| 7 | 运行时RDMA禁用 | 设备致命错误触发 | 运行时 | 日志/监控 |

### 2.2 场景1：RDMA全局不可用

**触发条件：**
```cpp
// rdma_helper.cpp:682-684
bool IsRdmaAvailable() {
    return g_rdma_available.load(butil::memory_order_acquire);
}
```

**可能原因：**

| **原因** | **说明** | **源码位置** |
|---------|---------|-------------|
| **动态库加载失败** | libibverbs.so/libibverbs.so.1 无法加载 | rdma_helper.cpp:344-361 |
| **无RDMA设备** | `ibv_get_device_list` 返回空 | rdma_helper.cpp:474-478 |
| **设备端口不活跃** | `attr.state != IBV_PORT_ACTIVE` | rdma_helper.cpp:425-428 |
| **GID不可用** | `FindRdmaGid()` 返回false | rdma_helper.cpp:498-500 |
| **设备致命错误** | `IBV_EVENT_DEVICE_FATAL` 事件触发 | rdma_helper.cpp:319-324 |

### 2.3 场景2：RDMA资源分配失败

**触发条件：**
```cpp
// rdma_endpoint.cpp:436-440 (客户端)
if (ep->AllocateResources() < 0) {
    LOG(WARNING) << "Fallback to tcp:" << s->description();
    s->_rdma_state = Socket::RDMA_OFF;
    ep->_state = FALLBACK_TCP;
    return NULL;
}
```

**可能原因：**

| **资源** | **失败原因** | **源码位置** |
|---------|-------------|-------------|
| **Completion Channel** | IbvCreateCompChannel失败 | rdma_endpoint.cpp:1107-1111 |
| **Send CQ** | IbvCreateCq失败 | rdma_endpoint.cpp:1122-1127 |
| **Recv CQ** | IbvCreateCq失败 | rdma_endpoint.cpp:1129-1134 |
| **QP** | IbvCreateQp失败 | rdma_endpoint.cpp:1136-1140 |
| **内存缓冲区** | sbuf/rbuf分配失败 | rdma_endpoint.cpp:1212-1223 |

### 2.4 场景3：对端不支持RDMA

**触发条件：**
```cpp
// rdma_endpoint.cpp:590-599 (服务端检测)
if (memcmp(data, MAGIC_STR, MAGIC_STR_LEN) != 0) {
    LOG_IF(INFO, FLAGS_rdma_trace_verbose) << "It seems that the "
        << "client does not use RDMA, fallback to TCP:"
        << s->description();
    s->_read_buf.append(data, MAGIC_STR_LEN);
    ep->_state = FALLBACK_TCP;
    s->_rdma_state = Socket::RDMA_OFF;
    ep->TryReadOnTcp();
    return NULL;
}
```

**可能原因：**
- 客户端未开启RDMA (`use_rdma = false`)
- 客户端编译时未启用RDMA (`BRPC_WITH_RDMA`未定义)
- 客户端与服务端协议不兼容

### 2.5 场景4：Hello参数协商失败

**触发条件：**
```cpp
// rdma_endpoint.cpp:348-358
bool HelloNegotiationValid(HelloMessage& msg) {
    if (msg.hello_ver == g_rdma_hello_version &&
        msg.impl_ver == g_rdma_impl_version &&
        msg.block_size >= MIN_BLOCK_SIZE &&
        msg.sq_size >= MIN_QP_SIZE &&
        msg.rq_size >= MIN_QP_SIZE) {
        return true;
    }
    return false;
}
```

**参数要求：**

| **参数** | **要求** | **默认值** | **配置项** |
|---------|---------|-----------|-----------|
| `hello_ver` | 必须等于2 | 2 | 硬编码 |
| `impl_ver` | 必须等于1 | 1 | 硬编码 |
| `block_size` | ≥ 1024字节 | 8KB-32B | `rdma_recv_block_type` |
| `sq_size` | ≥ 16 | 128 | `rdma_sq_size` |
| `rq_size` | ≥ 16 | 128 | `rdma_rq_size` |

### 2.6 场景5：QP状态转换失败

**QP状态转换流程：**

```mermaid
graph LR
    subgraph "**QP状态机**"
        A[**RESET**] --> B[**INIT**]
        B --> C[**RTR**]
        C --> D[**RTS**]
    end
    
    style A fill:#ffd7d7,stroke:#333,stroke-width:2px,color:#000
    style B fill:#fff3e1,stroke:#333,stroke-width:2px,color:#000
    style C fill:#e1f5ff,stroke:#333,stroke-width:2px,color:#000
    style D fill:#d7ffd7,stroke:#333,stroke-width:2px,color:#000
```

**触发条件：**
```cpp
// rdma_endpoint.cpp:1228-1304
int RdmaEndpoint::BringUpQp(uint16_t lid, ibv_gid gid, uint32_t qp_num) {
    // RESET -> INIT
    err = IbvModifyQp(_resource->qp, &attr, ...);
    if (err != 0) {
        LOG(WARNING) << "Fail to modify QP from RESET to INIT: " << berror(err);
        return -1;
    }
    
    // PostRecv
    if (PostRecv(_rq_size, true) < 0) {
        PLOG(WARNING) << "Fail to post recv wr";
        return -1;
    }
    
    // INIT -> RTR
    err = IbvModifyQp(_resource->qp, &attr, ...);
    if (err != 0) {
        LOG(WARNING) << "Fail to modify QP from INIT to RTR: " << berror(err);
        return -1;
    }
    
    // RTR -> RTS
    err = IbvModifyQp(_resource->qp, &attr, ...);
    if (err != 0) {
        LOG(WARNING) << "Fail to modify QP from RTR to RTS: " << berror(err);
        return -1;
    }
}
```

**可能原因：**

| **阶段** | **失败原因** |
|---------|-------------|
| RESET→INIT | pkey_index无效、端口号错误 |
| PostRecv | 内存池耗尽、lkey无效 |
| INIT→RTR | 远端GID/LID无效、QP号错误、MTU不匹配 |
| RTR→RTS | 超时参数错误、重试次数设置问题 |

### 2.7 场景6：对端ACK确认失败

**触发条件：**
```cpp
// rdma_endpoint.cpp:701-723 (服务端)
uint32_t flags = butil::NetToHost32(*tmp);
if (flags & ACK_MSG_RDMA_OK) {
    // RDMA成功
    s->_rdma_state = Socket::RDMA_ON;
    ep->_state = ESTABLISHED;
} else {
    // 退化为TCP
    s->_rdma_state = Socket::RDMA_OFF;
    ep->_state = FALLBACK_TCP;
}
```

**可能原因：**
- 对端在握手过程中遇到任何上述问题
- 对端资源不足，主动选择TCP

### 2.8 场景7：运行时RDMA禁用

**触发条件：**
```cpp
// rdma_helper.cpp:686-690
void GlobalDisableRdma() {
    if (g_rdma_available.exchange(false, butil::memory_order_acquire)) {
        LOG(FATAL) << "RDMA is disabled due to some unrecoverable problem";
    }
}
```

**触发事件：**
```cpp
// rdma_helper.cpp:319-324
case IBV_EVENT_DEVICE_FATAL: {
    GlobalDisableRdma();
    IbvAckAsyncEvent(&event);
    break;
}
```

---

## 3. 源码定位

### 3.1 关键文件

| **文件** | **路径** | **功能** |
|---------|---------|---------|
| **rdma_endpoint.cpp** | src/brpc/rdma/rdma_endpoint.cpp | RDMA端点实现，握手逻辑 |
| **rdma_endpoint.h** | src/brpc/rdma/rdma_endpoint.h | RDMA端点头文件，状态定义 |
| **rdma_helper.cpp** | src/brpc/rdma/rdma_helper.cpp | RDMA辅助函数，设备管理 |
| **rdma_helper.h** | src/brpc/rdma/rdma_helper.h | RDMA辅助函数头文件 |
| **block_pool.cpp** | src/brpc/rdma/block_pool.cpp | RDMA内存池管理 |

### 3.2 关键函数调用链

```
RdmaConnect::StartConnect() - src/brpc/rdma/rdma_endpoint.cpp:239
├── 检查RDMA可用性
│   └── IsRdmaAvailable() - src/brpc/rdma/rdma_helper.cpp:682
│       └── 若返回false → FALLBACK_TCP (行248-251)
└── 启动握手bthread
    └── RdmaEndpoint::ProcessHandshakeAtClient() - src/brpc/rdma/rdma_endpoint.cpp:424
        ├── 分配RDMA资源
        │   └── AllocateResources() - src/brpc/rdma/rdma_endpoint.cpp:1160
        │       ├── AllocateQpCq() - src/brpc/rdma/rdma_endpoint.cpp:1104
        │       │   ├── IbvCreateCompChannel() - 创建完成通道
        │       │   ├── IbvCreateCq() - 创建CQ
        │       │   └── AllocateQp() - 创建QP
        │       └── 若失败 → FALLBACK_TCP (行436-440)
        ├── 发送Hello消息
        │   └── WriteToFd() - src/brpc/rdma/rdma_endpoint.cpp:390
        │       └── 若失败 → FAILED (行462-469)
        ├── 接收Hello消息
        │   └── ReadFromFd() - src/brpc/rdma/rdma_endpoint.cpp:362
        │       └── 若失败 → FAILED (行473-480)
        ├── 验证Hello消息
        │   └── HelloNegotiationValid() - src/brpc/rdma/rdma_endpoint.cpp:348
        │       └── 若失败 → RDMA_OFF (行514-517)
        ├── QP状态转换
        │   └── BringUpQp() - src/brpc/rdma/rdma_endpoint.cpp:1228
        │       ├── IbvModifyQp(RESET→INIT)
        │       ├── PostRecv()
        │       ├── IbvModifyQp(INIT→RTR)
        │       ├── IbvModifyQp(RTR→RTS)
        │       └── 若失败 → RDMA_OFF (行531-533)
        └── 发送ACK消息
            └── WriteToFd()
                └── 根据RDMA状态设置 ESTABLISHED 或 FALLBACK_TCP (行556-564)

RdmaEndpoint::OnNewDataFromTcp() - src/brpc/rdma/rdma_endpoint.cpp:301
├── 检查RDMA可用性
│   └── IsRdmaAvailable() - src/brpc/rdma/rdma_helper.cpp:682
│       └── 若返回false → FALLBACK_TCP (行309-312)
└── 启动服务端握手
    └── RdmaEndpoint::ProcessHandshakeAtServer() - src/brpc/rdma/rdma_endpoint.cpp:571
        ├── 验证Magic字符串
        │   └── 若不匹配 → FALLBACK_TCP (行590-599)
        ├── 验证Hello消息
        │   └── HelloNegotiationValid()
        │       └── 若失败 → RDMA_OFF (行626-629)
        ├── 分配RDMA资源
        │   └── AllocateResources()
        │       └── 若失败 → RDMA_OFF (行643-646)
        ├── QP状态转换
        │   └── BringUpQp()
        │       └── 若失败 → RDMA_OFF (行649-652)
        └── 等待ACK消息
            └── 根据ACK标志设置 ESTABLISHED 或 FALLBACK_TCP (行704-723)
```

### 3.3 状态枚举定义

```cpp
// src/brpc/rdma/rdma_endpoint.h:114-129
enum State {
    UNINIT = 0x0,
    C_ALLOC_QPCQ = 0x1,     // 客户端：分配QP/CQ
    C_HELLO_SEND = 0x2,     // 客户端：发送Hello
    C_HELLO_WAIT = 0x3,     // 客户端：等待Hello
    C_BRINGUP_QP = 0x4,     // 客户端：启动QP
    C_ACK_SEND = 0x5,       // 客户端：发送ACK
    S_HELLO_WAIT = 0x11,    // 服务端：等待Hello
    S_ALLOC_QPCQ = 0x12,    // 服务端：分配QP/CQ
    S_BRINGUP_QP = 0x13,    // 服务端：启动QP
    S_HELLO_SEND = 0x14,    // 服务端：发送Hello
    S_ACK_WAIT = 0x15,      // 服务端：等待ACK
    ESTABLISHED = 0x100,    // RDMA连接建立
    FALLBACK_TCP = 0x200,   // 退化为TCP
    FAILED = 0x300          // 连接失败
};
```

---

## 4. 退化检测与规避

### 4.1 检测方法

#### 4.1.1 日志检测

开启RDMA详细日志：
```bash
--rdma_trace_verbose=true
```

**关键日志关键词：**

| **日志内容** | **含义** |
|-------------|---------|
| `"Fallback to tcp:"` | 明确的退化发生 |
| `"client does not use RDMA, fallback to TCP"` | 对端不支持RDMA |
| `"Fail to negotiate with server/client, fallback to tcp"` | 参数协商失败 |
| `"Fail to allocate rdma resources, fallback to tcp"` | 资源分配失败 |
| `"Fail to bringup QP, fallback to tcp"` | QP建立失败 |
| `"Client/Server handshake ends (use tcp)"` | 握手完成但使用TCP |
| `"RDMA is disabled due to some unrecoverable problem"` | RDMA被全局禁用 |

#### 4.1.2 状态检测

通过Socket的`_rdma_state`字段检测：
```cpp
// Socket结构中的RDMA状态
enum RdmaState {
    RDMA_UNKNOWN = 0,
    RDMA_OFF = 1,    // 退化为TCP
    RDMA_ON = 2      // RDMA正常
};
```

#### 4.1.3 监控指标

建议添加的监控指标：
- RDMA连接成功数
- RDMA连接退化数
- 退化原因分类统计

### 4.2 规避方法

#### 4.2.1 环境准备检查清单

| **检查项** | **命令** | **预期结果** |
|-----------|---------|-------------|
| **RDMA设备存在** | `ibv_devices` | 显示可用设备列表 |
| **设备端口活跃** | `ibv_devinfo` | state: PORT_ACTIVE |
| **动态库可用** | `ldconfig -p \| grep libibverbs` | 显示库路径 |
| **GID有效** | `cat /sys/class/infiniband/*/ports/*/gids/*` | 非全零GID |
| **内存锁定限制** | `ulimit -l` | unlimited 或足够大 |

#### 4.2.2 参数配置建议

```bash
# 基础参数
--rdma_sq_size=128              # SQ大小，建议≥16
--rdma_rq_size=128              # RQ大小，建议≥16
--rdma_recv_block_type=default  # 接收块类型

# 内存池参数
--rdma_memory_pool_initial_size_mb=1024  # 初始内存池大小
--rdma_memory_pool_increase_size_mb=1024 # 每次增长大小
--rdma_memory_pool_max_regions=3         # 最大内存区域数

# 调试参数
--rdma_trace_verbose=true       # 开启详细日志

# 设备选择（多设备时）
--rdma_device=mlx5_0            # 指定设备名
--rdma_port=1                   # 指定端口
--rdma_gid_index=-1             # GID索引，-1为自动选择最后一个
```

#### 4.2.3 版本一致性

**确保两端版本一致：**

| **参数** | **当前版本** | **说明** |
|---------|-------------|---------|
| `g_rdma_hello_version` | 2 | 握手协议版本 |
| `g_rdma_impl_version` | 1 | 实现版本 |

如果两端brpc版本差异较大，可能导致协商失败。

### 4.3 问题排查流程图

```mermaid
graph TB
    subgraph "**RDMA退化问题排查**"
        A[**发现RDMA退化**]
        B{**检查日志**}
        C{**IsRdmaAvailable<br/>返回false?**}
        D[**检查RDMA设备<br/>ibv_devices**]
        E{**设备存在且<br/>端口活跃?**}
        F[**检查动态库<br/>libibverbs.so**]
        G{**资源分配失败?**}
        H[**检查内存限制<br/>ulimit -l**]
        I[**检查QP/CQ数量限制**]
        J{**协商失败?**}
        K[**检查两端版本一致性**]
        L[**检查参数配置一致性**]
        M{**QP建立失败?**}
        N[**检查网络连通性**]
        O[**检查GID/LID有效性**]
        P[**问题定位完成**]
    end
    
    A --> B
    B --> C
    C -->|**是**| D
    C -->|**否**| G
    D --> E
    E -->|**否**| F
    E -->|**是**| P
    F --> P
    G -->|**是**| H
    G -->|**否**| J
    H --> I
    I --> P
    J -->|**是**| K
    J -->|**否**| M
    K --> L
    L --> P
    M -->|**是**| N
    M -->|**否**| P
    N --> O
    O --> P
    
    style A fill:#ffd7d7,stroke:#333,stroke-width:2px,color:#000
    style B fill:#fff3e1,stroke:#333,stroke-width:2px,color:#000
    style C fill:#e1f5ff,stroke:#333,stroke-width:2px,color:#000
    style D fill:#f5e1ff,stroke:#333,stroke-width:2px,color:#000
    style E fill:#e1f5ff,stroke:#333,stroke-width:2px,color:#000
    style F fill:#fffacd,stroke:#333,stroke-width:2px,color:#000
    style G fill:#e1f5ff,stroke:#333,stroke-width:2px,color:#000
    style H fill:#e8e1ff,stroke:#333,stroke-width:2px,color:#000
    style I fill:#ffd7d7,stroke:#333,stroke-width:2px,color:#000
    style J fill:#e1f5ff,stroke:#333,stroke-width:2px,color:#000
    style K fill:#d7ffd7,stroke:#333,stroke-width:2px,color:#000
    style L fill:#d7f5ff,stroke:#333,stroke-width:2px,color:#000
    style M fill:#e1f5ff,stroke:#333,stroke-width:2px,color:#000
    style N fill:#fff0d7,stroke:#333,stroke-width:2px,color:#000
    style O fill:#f0d7ff,stroke:#333,stroke-width:2px,color:#000
    style P fill:#d7ffd7,stroke:#333,stroke-width:2px,color:#000
```

---

## 5. 最佳实践

### 5.1 部署前检查

```bash
#!/bin/bash
# RDMA环境检查脚本

echo "=== 1. 检查RDMA设备 ==="
ibv_devices
if [ $? -ne 0 ]; then
    echo "ERROR: No RDMA devices found"
    exit 1
fi

echo "=== 2. 检查设备状态 ==="
ibv_devinfo | grep -E "(hca_id|state)"

echo "=== 3. 检查动态库 ==="
ldconfig -p | grep libibverbs

echo "=== 4. 检查内存限制 ==="
ulimit -l

echo "=== 5. 检查GID ==="
for gid in /sys/class/infiniband/*/ports/*/gids/*; do
    echo "$gid: $(cat $gid)"
done

echo "=== 检查完成 ==="
```

### 5.2 监控告警建议

| **指标** | **告警阈值** | **告警级别** |
|---------|-------------|-------------|
| RDMA退化比例 | > 5% | WARNING |
| RDMA退化比例 | > 20% | CRITICAL |
| RDMA全局禁用 | 发生即告警 | CRITICAL |
| 设备致命错误 | 发生即告警 | CRITICAL |

### 5.3 代码层面建议

1. **使用前检查RDMA状态：**
```cpp
// 检查Socket是否使用RDMA
if (socket->_rdma_state == Socket::RDMA_ON) {
    // RDMA路径
} else {
    // TCP路径
}
```

2. **优雅降级处理：**
```cpp
// 应用层感知退化，可以做相应调整
if (controller.rdma_state() == brpc::RDMA_OFF) {
    LOG(WARNING) << "Connection degraded to TCP, "
                 << "performance may be affected";
}
```

### 5.4 常见问题Q&A

| **问题** | **原因** | **解决方案** |
|---------|---------|-------------|
| 所有连接都退化 | RDMA设备不可用 | 检查硬件和驱动 |
| 部分连接退化 | 资源不足或网络问题 | 增加内存池大小，检查网络 |
| 新连接退化 | QP资源耗尽 | 增加`rdma_prepared_qp_cnt` |
| 间歇性退化 | 设备异步错误 | 查看`dmesg`日志 |

---

## 参考资料

1. [bRPC RDMA文档](docs/cn/rdma.md)
2. [InfiniBand Programming Manual](https://www.mellanox.com/related-docs/prod_software/RDMA_Aware_Programming_user_manual.pdf)
3. [libibverbs API](https://linux.die.net/man/3/ibv_create_qp)
