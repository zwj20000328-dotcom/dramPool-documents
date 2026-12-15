# DramPool 指标三项优化点（PPT 版）

每节固定四段：问题 / 方案 / 代码 / 收益。可直接按段粘贴。

---

## 1.1 KV Buffer slot size 动态注册

### 问题

- KV buffer pool 按 block size 分池，使用率必须按 size 分维度观测
- 静态指标表 `DrampoolMetricDefs()` 是编译期常量，写不出"每个 size 一个 gauge"
- block size 来自配置（`--kvcache-block-sizes`），个数与取值编译期均不可知
- UC::Metrics 是 name → value 模型，没有 label 维度可用

### 方案

每个配置的 slot size 在启动时拼后缀，注册成一个独立指标名；导出端再把后缀还原成 Prometheus label。

```
配置 512, 4096, 8192
  → 注册 drampool_buffer_pool_usage_ratio_512 / _4096 / _8192   （全部注册）
  → 导出 drampool_buffer_pool_usage_ratio{slot_size="512" / "4096" / "8192"}
```

### 代码

```cpp
// drampool_metrics.h:116  名字运行时拼接
inline std::string BufferPoolUsageRatioName(std::uint64_t slotSize)
{
    return std::string(kBufferPoolUsageRatio) + "_" + std::to_string(slotSize);
}

// drampool_metrics.h:271  静态表之外，按配置逐个注册
for (const auto slotSize : g_config.poolBlockSizes) {
    UC::Metrics::CreateStats(BufferPoolUsageRatioName(slotSize), "gauge");
}
```

```python
# metrics_config.py  导出端把数字后缀还原成 label
if metric_name.startswith(base_name + "_"):
    value = metric_name[len(base_name) + 1:]
    if value.isdigit():
        return definition, definition.dynamic_labels[0], value
```

### 收益

- 指标集随配置自动增减，改配置不改代码
- 一个名字承载任意多个 block size，Grafana 可直接 `max by (slot_size)`
- `dynamic_labels` 是框架级通用能力，未声明的指标走原路径、零影响

### 注意

- 最多 1 个 label，后缀必须全数字
- 重复 size 需先合并（`NormalizeBlockClasses`），否则同名重复注册
- 名字运行时生成，无法用 `NAME_TO_METRIC_ID()` 缓存，只能走 string 版 UpdateStats（调用点是低频 GC 循环）
- 注册是全集；上报由 `IsRevealed(size)` 过滤，只有服务过分配的池才写值 —— 两件事

---

## 1.2 metrics gate 的隔离逻辑

### 问题

- 初版 daemon 无条件调用 `SetupDrampoolMetrics()`
- 关闭 metrics 时 Reporter 线程不启动，没有任何人 drain
- 但业务打点照旧执行：线程持续注册、thread-local buffer 持续累积
- 结果是白付开销，且状态只增不减

### 方案

闸门放在框架初始化（`SetUp()`），而不是每个打点处。未初始化 → 所有 UpdateStats 在最内层守卫直接返回。

```
metrics.enabled = false
  → 跳过 SetupDrampoolMetrics()
  → isInited_ = false
  → UpdateStats() 第一道守卫 return
  → 零采集、零线程注册、零 buffer 写入
```

### 代码

```cpp
// drampool_daemon.cc:55  唯一闸门
if (g_config.metricsEnabled) { SetupDrampoolMetrics(); }

// metrics.cc:88  守卫在 API 最内层，业务侧无需任何判断
void Metrics::UpdateStats(MetricId id, double value)
{
    if (!isInited_.load(std::memory_order_acquire) || id == INVALID_METRIC_ID ||
        id >= metrics_.size()) {
        return;                       // 关闭时在此返回
    }
    RegisterCurrentThread();          // 不执行
    MetricBuffer::WriteGuard guard{*threadBuffer_};
    UpdateBuffer(*threadBuffer_, guard.Index(), id, value);
}
```

### 收益

关闭时的实际开销：

| 维度 | 开销 |
|---|---|
| 每次打点 | 1 次 atomic load(acquire) + 返回 |
| 线程注册 | 不发生 |
| buffer 写入 | 不发生 |
| Reporter 线程 | 不创建 |
| 输出目录 / 文件 | 不创建 |

41 个打点、ScopedTimer、队列 gauge 全部无需 `if (metricsEnabled)`，业务代码零侵入；与 Python 侧 `setup_ucm_metrics()` 的跳过逻辑同构。

### 注意

- `CreateStats` 未 SetUp 时会 throw，所以注册必须整体跳过
- `SetUp()` 是幂等一次性开关，关闭 → 开启需重启进程

---

## 1.3 getUsedCount 性能开销

### 问题

初版把 used-slot 计数做进了共享 `BufferPool`：

```cpp
// buffer_pool.h（改前）
std::atomic<std::uint64_t> used_{0};
// buffer_pool.cc：Allocate / Free / Reset 各一次原子操作
used_.fetch_add(1, std::memory_order_relaxed);
used_.fetch_sub(1, std::memory_order_relaxed);
```

- 只有 DramPool 需要这个数，但 posix / cache / flag 所有使用者都在付原子 RMW
- Allocate / Free 是每 entry 级热路径，一个 batch 有多少 entry 就多少次
- IndexPool 是无锁 freelist + ABA 版本号 CAS，本身不维护计数；遍历统计是 O(n)，不可行

### 方案

谁需要谁付：计数下沉到需要它的一方，并按线程归属选择计数器类型。

| 池 | 访问线程 | 计数器 |
|---|---|---|
| data pool（按 size） | 多线程 | `atomic<uint64_t>` per size → BufferManager::usedBySize_ |
| flag pool | 仅 CompletionPoller | 普通 `size_t`，非原子 → flagPoolUsed_ |
| 共享 BufferPool | 所有 store | 不再有计数器 |

### 代码

```cpp
// buffer_manager.h:167 / 207  data pool：计数下沉，只有 DramPool 付费
auto st = pool->Free(slot);
if (st.Success()) { AdjustUsed(size, -1); }

void AdjustUsed(std::size_t size, std::int64_t delta)
{
    const auto it = usedBySize_.find(size);
    if (it == usedBySize_.end()) { return; }
    if (delta > 0)      { it->second.fetch_add(1, std::memory_order_relaxed); }
    else if (delta < 0) { it->second.fetch_sub(1, std::memory_order_relaxed); }
}

// completion_poller.h:57  flag pool 单线程 → 退化为普通自增
std::size_t flagPoolUsed_{0};
++flagPoolUsed_;   // SubmitResponse 分配成功
--flagPoolUsed_;   // ReleaseResponseBuffer 释放成功
```

### 收益

- 共享 BufferPool 热路径回到零额外原子操作，其它 store 完全不付费
- flag 路径从 atomic RMW（x86 `lock xadd`，全屏障）降为普通 `inc`
- 读取用 relaxed，且只在 GC 周期发生，不进热路径
- 计数与 pool 生命周期解耦，Reset 一并清空，不残留脏值

### 注意

- Free 必须用与 Allocate 相同的 size，否则错配 size 的计数会漂移
- `flagPoolUsed_` 的正确性依赖单写者假设；一旦有别的线程碰 flag 池，必须改回 atomic
- 队列 gauge 同理：request size 只由 TaskWorker 写、completion size 只由 Poller 写

---

## 一页总结

| 优化点 | 核心手法 | 本质 |
|---|---|---|
| 1.1 动态注册 | 每个配置的 slot size 拼后缀注册成独立指标名 | 在编译期常量表之外按配置扩展指标集，用名字后缀表达维度 |
| 1.2 gate 隔离 | 闸门放在 SetUp()，守卫在 API 最内层 | 关闭时零成本，且业务代码零侵入 |
| 1.3 计数下沉 | 谁需要谁付 + 按线程归属选计数器类型 | 把开销从共享热路径挪到需要它的低频路径 |