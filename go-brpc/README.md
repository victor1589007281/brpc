# go-brpc

Go语言实现的brpc RPC框架，完全兼容Apache brpc的核心功能。

## 特性

### 核心功能
- **Server**: 支持多协议的RPC服务端
- **Channel**: RPC客户端，支持同步/异步调用
- **Controller**: RPC调用参数控制器

### 协议支持
- HTTP/HTTP2
- gRPC
- baidu_std (brpc标准协议)
- Redis
- Memcache

### 负载均衡
- Round Robin (轮询)
- Random (随机)
- Weighted Round Robin (加权轮询)
- Weighted Random (加权随机)
- Consistent Hashing (一致性哈希)
- Locality Aware (位置感知)

### 命名服务
- DNS
- File (文件列表)
- List (静态列表)
- Consul
- Nacos

### 高级功能
- 熔断器 (Circuit Breaker)
- 限流器 (Rate Limiter)
- 超时和重试机制
- Backup Request
- SSL/TLS支持
- 流式RPC
- 压缩 (gzip, snappy)
- bvar统计监控

## 快速开始

### 安装

```bash
go get github.com/apache/brpc/go-brpc
```

### 服务端示例

```go
package main

import (
    "github.com/apache/brpc/go-brpc/brpc"
    "github.com/apache/brpc/go-brpc/brpc/server"
)

func main() {
    // 创建服务器
    srv := server.NewServer()
    
    // 配置服务器选项
    opts := &server.Options{
        Port:           8080,
        NumThreads:     0, // 0表示使用CPU核心数
        MaxConcurrency: 1000,
    }
    
    // 注册服务
    srv.AddService(&EchoService{})
    
    // 启动服务器
    if err := srv.Start(opts); err != nil {
        panic(err)
    }
    
    // 等待服务器退出
    srv.RunUntilAskedToQuit()
}
```

### 客户端示例

```go
package main

import (
    "context"
    "github.com/apache/brpc/go-brpc/brpc"
    "github.com/apache/brpc/go-brpc/brpc/channel"
)

func main() {
    // 创建Channel
    ch := channel.NewChannel()
    
    // 初始化连接
    opts := &channel.Options{
        Protocol:       "baidu_std",
        ConnectionType: "single",
        TimeoutMs:      500,
        MaxRetry:       3,
    }
    
    if err := ch.Init("list://127.0.0.1:8080", "rr", opts); err != nil {
        panic(err)
    }
    
    // 创建Controller
    cntl := brpc.NewController()
    cntl.SetTimeoutMs(1000)
    
    // 发起RPC调用
    req := &EchoRequest{Message: "Hello"}
    resp := &EchoResponse{}
    
    err := ch.CallMethod(context.Background(), "EchoService", "Echo", cntl, req, resp)
    if err != nil {
        panic(err)
    }
    
    fmt.Println("Response:", resp.Message)
}
```

## 项目结构

```
go-brpc/
├── brpc/                    # 核心RPC模块
│   ├── server/              # 服务端实现
│   ├── channel/             # 客户端实现
│   ├── controller/          # 控制器
│   ├── protocol/            # 协议实现
│   ├── loadbalancer/        # 负载均衡
│   ├── naming/              # 命名服务
│   ├── circuitbreaker/      # 熔断器
│   ├── ratelimiter/         # 限流器
│   ├── compress/            # 压缩
│   ├── stream/              # 流式RPC
│   └── ssl/                 # SSL/TLS
├── bvar/                    # 统计变量模块
├── butil/                   # 工具库
├── example/                 # 示例代码
└── test/                    # 测试代码
```

## 性能

go-brpc利用Go语言的goroutine实现高并发，单机可达到百万级QPS。

## License

Apache License 2.0
