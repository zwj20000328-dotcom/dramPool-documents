# DramPool 指标数据链路

```mermaid
%%{init: {'look': 'handDrawn', 'flowchart': {'rankSpacing': 18, 'nodeSpacing': 20, 'padding': 4, 'wrappingWidth': 600}}}%%
flowchart TD
    subgraph CPP["DramPool 进程 "]
        A["业务打点 → UpdateStats → thread-local 双 buffer（无锁）"]
        B["Reporter 线程 10s：增量累加为进程级累计值"]
        C["单行 JSON → tmp + rename 原子覆盖写"]
        A --> B --> C
    end

    subgraph PY["UCM/Scheduler 回流"]
        D["flock 选主 → 尾部读取最新完整快照"]
        E["累计转增量：Counter/Histogram delta，Gauge 直取"]
        F["ucmmetrics → Dispatcher → Prometheus ／ vLLM connector"]
        D --> E --> F
    end

    C -->|"JSON 快照文件"| D
```

## 请求处理线程与队列交接

```mermaid
%%{init: {'look': 'handDrawn', 'flowchart': {'rankSpacing': 40, 'nodeSpacing': 22, 'padding': 8, 'wrappingWidth': 360, 'curve': 'basis'}}}%%
flowchart LR
    subgraph RX["① RequestReceiver 线程"]
        direction TB
        RT["TCP 收包 + Unpack"]
        R1["TryPush"]
        R2["失败则 sleep 重试<br/>B1 链"]
        RT ~~~ R1
        R1 -.->|"队满"| R2
        R2 -.->|"重试"| R1
    end

    QB["requestQueue<br/>SPSC 65536"]

    subgraph TW["② TaskWorker 线程"]
        direction TB
        WT["业务处理"]
        W1["TryPop"]
        W2["Push"]
        W3["队满则阻塞<br/>B3 链"]
        WT ~~~ W1
        W1 --> W2
        W2 -.->|"队满"| W3
        W3 -.->|"重试"| W2
    end

    CB["completionQueue<br/>SPSC 65536"]

    subgraph CP["③ CompletionPoller 线程"]
        direction TB
        PT["响应回填"]
        P1["TryPop"]
        P2["pending_ deque"]
        P3["flag 池 NoSpace<br/>留 pending 重试 · B2 链"]
        PT ~~~ P1
        P1 --> P2
        P2 -.->|"NoSpace"| P3
        P3 -.->|"重试"| P2
    end

    RX -->|"TryPush"| QB
    QB -->|"TryPop"| TW
    TW -->|"Push"| CB
    CB -->|"TryPop"| CP

    classDef queue stroke:#c9922e,stroke-width:2px
    classDef block stroke:#c0504d,stroke-width:2px
    class QB,CB queue
    class R2,W3,P3 block
    classDef ghost fill:none,stroke:none,color:#555
    class RT,WT,PT ghost
```
