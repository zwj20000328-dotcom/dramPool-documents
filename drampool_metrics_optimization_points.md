---
title: DramPool 指标三项优化点
tags:
  - drampool
  - metrics
  - optimization
aliases:
  - DramPool Metrics 优化点
---

# DramPool 指标三项优化点

> [!info] 对应提交
> `0fde501b` [Opt] Move DramPool slot-used counting out of shared BufferPool ·
> `900b5e62` [Fix] Isolate DramPool metrics collection when disabled ·
> PR #1394 主体实现

---

## 1.1 KV Buffer slot size 动态注册

### 问题

- KV buffer pool **按 block size 分池**（`pools_` 是 `size → BufferPool` 的 map），使用率必须按 size 分维度看
- 静态指标表 `DrampoolMetricDefs()` 是**编译期常量**，写不出"每个 block size 一个 gauge"
- block size 由配置决定（`--kvcache-block-sizes` / YAML），**编译期不可知**，个数也不定
- `UC::Metrics` 传输模型是 `name → value`，**没有 label 维度**，无法用一个名字带多个维度值

### 方案

**每个配置的 slot size 在启动时动态注册成一个独立指标名，用名字后缀区分**

```
配置 --kvcache-block-sizes 512,4096,8192
        ↓  SetupDrampoolMetrics() 遍历 g_config.poolBlockSizes
注册 drampool_buffer_pool_usage_ratio_512
     drampool_buffer_pool_usage_ratio_4096
     drampool_buffer_pool_usage_ratio_8192     ← 三个独立 gauge，全部注册
        ↓  全程按 wire name 做 key
导出 drampool_buffer_pool_usage_ratio{slot_size="512"}
     drampool_buffer_pool_usage_ratio{slot_size="4096"}
     drampool_buffer_pool_usage_ratio{slot_size="8192"}
```

后缀就是维度值：**注册名带后缀 → Prometheus 还原成真 label**。

### 代码

**① 名字在运行时拼接**（`drampool_metrics.h:116-119`）

```cpp
inline std::string BufferPoolUsageRatioName(std::uint64_t slotSize)
{
    return std::string(kBufferPoolUsageRatio) + "_" + std::to_string(slotSize);
}
```

**② 注册期：静态表之外，按配置逐个建 gauge**（`drampool_metrics.h:259-274`）

```cpp
inline void SetupDrampoolMetrics()
{
    UC::Metrics::SetUp();
    for (const auto& def : DrampoolMetricDefs()) { /* 41 项编译期已知的静态指标 */ }
    // F-supplement: dynamic data-pool usage gauges, one per block size.
    for (const auto slotSize : g_config.poolBlockSizes) {
        UC::Metrics::CreateStats(BufferPoolUsageRatioName(slotSize), "gauge");
    }
}
```

> [!important] 这就是"动态注册"
> 这几个 gauge **不在** `DrampoolMetricDefs()` 里（表里只有注释说明），
> 名字由配置在运行时生成，**每个配置的 size 都注册**，与是否被使用过无关。
> 因此 `SetupDrampoolMetrics()` 必须在**配置解析完成之后**调用。

**③ 未注册的名字会被静默丢弃** —— 所以必须先注册再上报

```cpp
// metrics.cc:88-91  id 解析不到就直接 return
if (!isInited_.load(...) || id == INVALID_METRIC_ID || id >= metrics_.size()) { return; }
```

**④ 导出端把后缀还原成 label**（`metrics_config.py`，三条导出路径共用）

```python
def split_dynamic_metric_name(metric_name, bases):
    for base_name, definition in bases:
        prefix = base_name + "_"
        if metric_name.startswith(prefix):
            value = metric_name[len(prefix):]
            if value.isdigit():                       # 后缀必须全数字
                return definition, definition.dynamic_labels[0], value
    return None
```

Python 侧同样要补注册：`resource_reporter.py::_ensure_gauges_registered()` 对首次见到的
`..._ratio_<size>` 调 `create_stats`，因为动态名不在静态配置里。

### 收益

- 一个指标名承载**任意多个** block size 维度，配置改了就自动增减，**无需改代码**
- 框架获得**通用动态 label 能力**（`dynamic_labels` 字段），不止 DramPool 可用
- Prometheus / Grafana 侧是标准 label，可以 `max by (slot_size)` 直接分组
- 未声明 `dynamic_labels` 的指标走原精确匹配路径，**零影响**

### 注意

- 目前**最多 1 个** label，后缀**必须全数字**
- 重复 block size 必须先合并（`NormalizeBlockClasses`），否则同一个名字注册两次 → JSON 重复 key、重复 Prometheus 序列
- 名字运行时拼接，无法用 `NAME_TO_METRIC_ID()` 缓存，只能走 **string 版 `UpdateStats`**（每次一次 hash 查表）；调用点是低频 GC 循环，可接受

> [!note] 与"曝光"是两件事
> **注册**：所有配置的 size 全注册（上面②）。
> **上报**：GC 循环里 `IsRevealed(size)` 过滤，只有服务过分配的池才写值，
> 避免从未使用的池在图上画 0% 平线；一旦曝光就常驻（排空回 0 仍报 0）。
> 即"注册全集、上报子集"，`buffer_manager.h:138 / 194-205`、`drampool_server.cc:503`。

---

## 1.2 metrics gate 的隔离逻辑

### 问题

- 初版 daemon **无条件** `SetupDrampoolMetrics()`
- 关闭 metrics 时：Reporter 线程不启动 → **没人 drain**
- 但打点仍在跑 → thread-local buffer 持续注册、累积，**白付开销 + 状态只增不减**

### 方案

**把闸门放在 `SetUp()`，而不是每个打点处**

```
metrics.enabled = false
   → 不调 SetupDrampoolMetrics()
   → UC::Metrics 未初始化（isInited_ = false）
   → 所有 UpdateStats() 在第一道守卫 return
   → 零采集、零线程注册、零 buffer 写入
```

### 代码

**① 闸门只有一处**（`drampool_daemon.cc:51-55`）

```cpp
// Same gate as the Python side (setup_ucm_metrics() only calls set_up() when
// metrics are enabled): skipping registration leaves UC::Metrics uninitialized
// (isInited_ false), so every UpdateStats() no-ops at its first guard instead
// of accumulating stats nobody drains.
if (g_config.metricsEnabled) { SetupDrampoolMetrics(); }
```

**② 守卫在 API 最内层，无需改任何打点**（`metrics.cc:86-95`）

```cpp
void Metrics::UpdateStats(MetricId id, double value)
{
    if (!isInited_.load(std::memory_order_acquire) || id == INVALID_METRIC_ID ||
        id >= metrics_.size()) {
        return;                              // ← 关闭时在这里返回
    }
    RegisterCurrentThread();                 // 不会执行：不注册线程
    MetricBuffer::WriteGuard guard{*threadBuffer_};
    UpdateBuffer(*threadBuffer_, guard.Index(), id, value);
}
```

**③ Reporter 自己也二次确认**（`metrics_reporter.cc:Start()`）

```cpp
if (!g_config.metricsEnabled) {
    UC_INFO_UNLIMITED("DramPool metrics reporter is disabled");
    return Status::OK();                     // 不建线程、不建目录
}
```

**④ 与 Python 侧同构**（`metrics_config.py:200-204`）

```python
def setup_ucm_metrics(config):
    definitions = get_metric_definitions(config)
    if not definitions:
        return []                            # 无定义 → 同样跳过 set_up()
    ucmmetrics.set_up()
```

### 收益

| 维度 | 关闭时的实际开销 |
|---|---|
| 打点调用 | 1 次 `atomic load(acquire)` + 返回 |
| 线程注册 | 不发生（`RegisterCurrentThread` 未执行） |
| buffer 写入 | 不发生（无 `WriteGuard`、无 hash 写入） |
| Reporter 线程 | 不创建 |
| 输出目录 / 文件 | 不创建 |

> [!important] 关键设计
> 闸门放在**框架初始化**而非业务分支：41 个打点、`ScopedTimer`、队列 gauge
> 全部无需 `if (metricsEnabled)` 判断，业务代码保持干净。

### 注意

- `CreateStats` 在未 `SetUp` 时会 **throw**（`metrics.cc:47-49`），所以注册必须整体跳过，不能只跳一半
- 关闭 → 开启需要重启进程：`SetUp()` 是幂等一次性开关（`metrics.h:133-140`）

---

## 1.3 getUsedCount 性能开销

### 问题

初版把 used-slot 计数做进了**共享** `BufferPool`：

```cpp
// ucm/shared/pool/buffer_pool.h（改前）
std::uint64_t GetUsedCount() const { return used_.load(std::memory_order_relaxed); }
std::atomic<std::uint64_t> used_{0};

// buffer_pool.cc：Allocate / Free / Reset 各一次原子操作
used_.fetch_add(1, std::memory_order_relaxed);
used_.fetch_sub(1, std::memory_order_relaxed);
used_.store(0, std::memory_order_relaxed);
```

三个问题：

1. **只有 DramPool 需要这个数**，但 posix / cache / flag 等所有 `BufferPool` 使用者都在付原子 RMW
2. `Allocate` / `Free` 是**每 entry 级热路径**（一个 batch 有多少 entry 就多少次）
3. `IndexPool` 是**无锁 freelist + ABA 版本号 CAS**，本身**不维护 used 计数** —— 想要"遍历统计"是 O(n)，不可行；只能额外加计数器

### 方案

**按"谁需要谁付"下沉计数，并按线程归属选择计数器类型**

| 池 | 访问线程 | 计数器 | 位置 |
|---|---|---|---|
| data pool（按 size） | 多线程（TaskWorker / GC / 淘汰） | `atomic<uint64_t>` per size | `BufferManager::usedBySize_` |
| flag pool | **仅 CompletionPoller 单线程** | 普通 `size_t`，**非原子** | `CompletionPoller::flagPoolUsed_` |
| 共享 `BufferPool` | 所有 store | **不再有计数器** | — |

### 代码

**① 共享 BufferPool 彻底移除**（`0fde501b`：`.h` −4 行 / `.cc` −3 行）

```cpp
// 删除 GetUsedCount() / used_ / 三处 fetch_add·fetch_sub·store
std::size_t GetSlotCount() const { return slotNum_; }   // 只保留容量
```

**② data pool：计数下沉到 BufferManager**（`buffer_manager.h:167 / 207-215`）

```cpp
// The used-slot counter lives here (per size), not in BufferPool: only
// DramPool reports it, so shared BufferPool users should not pay for it.
auto st = pool->Free(slot);
if (st.Success()) { AdjustUsed(size, -1); }

void AdjustUsed(std::size_t size, std::int64_t delta)
{
    const auto it = usedBySize_.find(size);
    if (it == usedBySize_.end()) { return; }
    if (delta > 0)      { it->second.fetch_add(..., std::memory_order_relaxed); }
    else if (delta < 0) { it->second.fetch_sub(..., std::memory_order_relaxed); }
}
```

**③ flag pool：单线程 → 退化为普通自增**（`completion_poller.h:50-57`、`.cc:139 / 301`）

```cpp
// The flag pool is touched only by the poller thread,
// so flagPoolUsed_ is a plain counter rather than an atomic.
std::size_t flagPoolUsed_{0};

++flagPoolUsed_;        // SubmitResponse 分配成功
--flagPoolUsed_;        // ReleaseResponseBuffer 释放成功
```

**④ 读取只在低频 GC 循环**（`buffer_manager.h:176-186`）

```cpp
double GetUsedSlotRatio(std::size_t size) const
{
    ...
    return static_cast<double>(usedIt->second.load(std::memory_order_relaxed)) /
           static_cast<double>(it->second->GetSlotCount());
}
```

### 收益

- 共享 `BufferPool` 热路径**回到零额外原子操作**，其它 store 完全不付费
- flag pool 路径从 `atomic RMW`（x86 `lock xadd`，全屏障）降为**普通 `inc`**
- 读取用 `relaxed`，且只在 GC 周期发生 —— **不进热路径**
- 计数与 pool 生命周期解耦：`Reset()` 一并清空，不会残留脏值

### 注意

> [!warning] 契约
> `Free` 必须用与 `Allocate` **相同的 size**，否则错配 size 的计数会漂移。
> 这条契约写在 `buffer_manager.h:163-165` 的注释里，改动调用方时要守住。

- `flagPoolUsed_` 的正确性**依赖单写者假设**：一旦有别的线程碰 flag 池，必须改回 atomic
- 同理，队列 gauge 也依赖单写者（request size 只由 TaskWorker 写、completion size 只由 Poller 写）

---

## 一页总结

| 优化点 | 核心手法 | 本质 |
|---|---|---|
| 1.1 动态注册 | 每个配置的 slot size 拼后缀注册成独立指标名 | 在编译期常量表之外**按配置扩展指标集**，用名字后缀表达维度 |
| 1.2 gate 隔离 | 闸门放在 `SetUp()`，守卫在 API 最内层 | 关闭时**零成本**，且业务代码零侵入 |
| 1.3 计数下沉 | 谁需要谁付 + 按线程归属选计数器类型 | 把开销从**共享热路径**挪到**需要它的低频路径** |