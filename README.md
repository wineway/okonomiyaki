# okonomiyaki

一个面向高性能应用的 C++26 基础库。当前提供按分片运行的协程调度器、外部事件 Poller 和兼容
`std::pmr` 的分片内存分配器。每个工作线程启动时默认预分配 16 MiB。运行时只依赖 C++ 标准库和系统线程库。

## 快速开始

需要 CMake 3.30 或更高版本，以及支持 C++26 模式的编译器和标准库。预设使用
Ninja。当前在 Linux、GCC 15.2 和 CMake 4.2 上验证过。

```sh
cmake --preset debug
cmake --build --preset debug
ctest --preset debug
./build/debug/okonomiyaki_example
```

[双分片示例](examples/shards.cpp) 将 1 到 8 分成两组，在各自的分片上求和。
分片 0 在等待分片 1 的结果时可以执行其他协程，合并后输出 `sum(1..8) = 36`。

## 提交协程

```cpp
#include <okonomiyaki/runtime/scheduler.hpp>

namespace rt = okonomiyaki::runtime;

rt::task<int> increment(int value) {
    co_await rt::this_shard::yield();
    co_return value + 1;
}

int main() {
    rt::scheduler scheduler{2};
    auto result = scheduler.submit(1, [input = 41]() -> rt::task<int> {
        co_return co_await increment(input);
    });
    return result.get() == 42 ? 0 : 1;
}
```

采用 share-nothing 架构。每个分片独占工作线程、FIFO 就绪队列、本地内存池和协程帧缓存，各分片不窃取任务。
同一调度器按发送方与接收方组成 **N × N** 通信矩阵。对角线上的本地提交、`yield()` 和等待者恢复
使用分片自己的就绪队列。没有跨分片消息时，每轮只检查本地积压和自己的事件标志，无需扫描其他分片。

默认配置下，每个非对角线位置只有一个生产者和一个消费者。请求、响应各用一条 SPSC 环，
跨分片恢复等待者和归还 Future 状态或协程帧各用一条按批传输的 SPSC 链表。环满后，新批次按序进入
独立的 SPSC 溢出链表，接收方先取环内消息，再接管溢出批次。每条队列内保持 FIFO，不同队列间没有
全局顺序保证。外部线程和跨调度器投递使用多生产者收件箱。

收到跨分片通知时，少于 28 个分片的调度器直接检查所有入站链路。达到 28 个分片后，
发送方在同一次唤醒操作中标记来源，接收方只检查被标记的组。32 位事件字可容纳 29 组，
同组的所有发送方都会被检查。关闭前仍做完整检查。分组减少了稀疏通信时的扫描量，
通信矩阵与环槽仍在启动时分配，空间开销随分片数的平方增长。

每个分片的外部收件箱是一条多生产者、单消费者（MPSC）队列。生产者用 CAS 在队尾预留位置，
再发布指向新节点的链接。队列从空变为非空时通知分片。若生产者在这两步之间被抢占，
后续节点会等它完成发布，分片可以继续执行本地任务。缺失的链接补齐时会再次通知分片。
关闭时，分片等待已接收的任务和已挂起的协程处理完毕，再用同一个队尾指针封闭空队列。

工作线程每轮最多按 FIFO 取出 `inbox_budget` 个节点，剩余节点下一轮继续处理。
通过收件箱恢复的等待者计入同一限额。外部队列和唤醒标志各自按 64 字节对齐。
本地就绪队列仍使用普通指针，节点进入外部收件箱时才将同一块存储用作原子链接。
`inbox_budget` 控制接入速度，不限制提交总数或提供背压，也不改变分片内直接提交和默认 SPSC 通信。

- `scheduler{n}` 启动 `n` 个分片，编号从 0 开始。`this_shard::id()` 返回当前编号。
- `submit(id, factory)` 只接受工厂。`factory()` 必须返回 `rt::task<T>`，直接传入 `task` 会编译失败。
  无参协程函数可直接传给 `scheduler.submit(0, run)`。需要传参时写 `scheduler.submit(0, [x] { return increment(x); })`。
  调度器在目标分片调用工厂，并让工厂及其值捕获存活到协程结束。
  带捕获的协程 lambda 应直接作为工厂传入，避免临时闭包提前销毁。
  模板参数 [`rt::frame_stack_mode`](#按调用链分配协程帧) 可单独选择本次提交的帧分配方式。
- `task<T>` 支持值和 `void`，只能移动和消费一次。使用 `co_await` 等待子任务、
  `rt::future<T>`、[有界 SPSC 队列操作](#单分片有界-spsc-队列) 或
  [`fuse` 组合对象](#在一个协程帧内组合-future-和同步计算)，
  使用 `co_await rt::this_shard::yield()` 将当前协程放到本分片队尾。
- `submit` 返回 `rt::future<T>`。在协程中使用 `co_await scheduler.submit(...)`
  或 `co_await std::move(result)`，完成后回到原分片。工作线程阻塞等待未完成的
  `rt::future` 会抛出 `std::logic_error`。调度器外可使用 `get()`、`wait()`、
  `wait_for()` 或 `wait_until()`。非正的 `wait_for()` 时长只检查当前状态。
  正时长向上取整到稳定时钟的刻度，超出范围的截止时间取该时钟的最大时间点。
  异常由 `get()` 或 `co_await` 重新抛出。
- 在调度器外调用 `shutdown()` 或析构调度器会停止接收任务，等已接收的任务完成，
  再回收线程。关闭期间仍接收已挂起协程的结果，并等所有已发送请求的回复返回，包括已丢弃
  Future 的请求。外部 promise 必须完成或销毁，
  否则等待它的任务会阻止关闭。重复调用 `shutdown()` 是安全的。

### 外部线程批量提交

外部线程已经持有一批工作时，可以调用 `submit_external_batch(shard_id, count, factory)`。
一次调用在目标分片的外部队列中预留一段连续位置，通过一次成功的队尾 CAS 接入整批。每个任务仍有独立的
Future。单个请求可直接用 `submit`，无需等下一批。

```cpp
rt::scheduler scheduler{2};
auto results = scheduler.submit_external_batch(1, 16, [base = 100](std::size_t i) -> rt::task<int> {
    co_await rt::this_shard::yield();
    co_return base + static_cast<int>(i);
});
for (std::size_t i = 0; i < results.size(); ++i) {
    if (results[i].get() != 100 + static_cast<int>(i)) {
        throw std::runtime_error("unexpected result");
    }
}
```

- 工厂必须可复制。目标分片用索引 `0` 到 `count - 1` 调用各自的工厂副本，返回的
  `std::vector<rt::future<T>>` 按索引排列。批内启动顺序遵守 FIFO，挂起后的完成顺序可以不同。
- 准备或接入失败会抛出异常，整批任务都不会执行。接收后，任务异常只影响对应的 Future。
  在有效分片上、调度器仍接收工作时，数量为零会返回空向量。
- 该接口供调度器外部的线程使用。在分片线程中调用会抛出 `std::logic_error`，分片内和分片间
  沿用 `submit`。消费仍按任务数扣除 `inbox_budget`，一个大批次可以分多轮接入。
- 已有成批轻任务时，可先试每批 16 项，并单独限制在途数量。
  [运行时基准](benchmarks/runtime.cpp)每次最多提交 512 项，逐项取回结果后再开下一窗。
  生产者持续快于消费者时，限制在途数量能控制未完成 Future 占用的内存。

### 分片内调度

| 使用场景 | 调用示例 | 顺序与所有权 |
| --- | --- | --- |
| 直接调用子协程 | `co_await increment(41)` | 直接进入子协程，完成后切回父协程 |
| 在当前分片排队并立即等待 | `co_await increment(41).queued()` | 子协程启动和父协程恢复都遵守 FIFO，父协程持有子帧 |
| 一起启动多个本地子协程 | `co_await rt::when_all{increment(1), increment(2)}` | 子协程按输入顺序进入 FIFO，父协程等整组完成 |
| 独立投递或跨分片 | `auto f = scheduler.submit(id, [] { return increment(41); });` | 调度器持有独立根任务，结果可用 Future 稍后读取 |

前三种调用都无需 Future。`queued()` 消费一个右值任务，等到 `co_await` 时才排队。
对于已经命名的任务，可写 `co_await std::move(work).queued()`。子任务属于当前工作的一部分，
关闭期间仍可完成。需要在等待前就启动任务时，先调用 `submit`，稍后再等待结果。

**每次 `submit` 都创建独立的根任务**，即使目标就是当前分片。`co_await scheduler.submit(...)`
会等待返回的 Future，两条调用链仍各自独立。提交方也可以丢弃 Future 并先结束，调度器仍会
执行已接收的任务。此时工厂应按值捕获需要的数据，避免引用提交方已经销毁的局部变量。

同分片和外部线程的 `submit(id, factory)` 将工厂、队列节点和 Future 状态放进一次分配中。工厂排到队首
时才创建业务协程，结束时直接交付结果或异常。
需要析构的捕获对象在任务结束后释放。平凡可析构的工厂直接内嵌在任务记录中，省去额外的存活标记。
存放工厂的空间随共享状态回收。

`yield()` 始终挂起当前协程。已有其他就绪任务时，当前协程排到队尾，工作线程继续执行队首任务。
队列为空且本轮还有额度时，`await_suspend` 返回 `false`，直接恢复刚挂起的协程并扣除一次调度额度。
额度用完后，协程重新排队。每轮最多进行 64 次本地调度，让收件箱、跨分片消息和 Poller 都有机会推进。
这个限额只约束调度次数，长时间计算的任务仍需主动让出执行权。

### 单分片有界 SPSC 队列

[`rt::spsc_queue`](include/okonomiyaki/runtime/spsc_queue.hpp) 连接同一分片上的一个生产者和一个消费者。
队满时只挂起发送协程，队空时只挂起接收协程，工作线程可以继续调度。下面的例子用两个槽传递四个值。

```cpp
#include <okonomiyaki/runtime/scheduler.hpp>

namespace rt = okonomiyaki::runtime;
using queue = rt::spsc_queue<int, 2>;

rt::task<> produce(queue& q) {
    for (int i = 1; i <= 4; ++i) {
        if (!(co_await q.push(i))) {
            co_return;
        }
    }
    q.close();
}

rt::task<int> consume(queue& q) {
    int sum = 0;
    while (auto value = co_await q.pop()) {
        sum += *value;
    }
    co_return sum;
}

rt::task<int> pipeline() {
    queue q;
    auto [_, sum] = co_await rt::when_all{produce(q), consume(q)};
    co_return sum;
}

int main() {
    rt::scheduler scheduler{1};
    return scheduler.submit(0, pipeline).get() == 10 ? 0 : 1;
}
```

- `rt::spsc_queue<T, N> q` 内嵌 N 个槽。`rt::spsc_queue<T> q{n}` 在构造时分配一次环形缓冲区，
  分片内使用本分片的内存区，分片外使用默认 PMR 资源。容量必须大于零。T 可只移动，移动构造和析构须不抛异常。
- `co_await q.push(value)` 被接收后返回 `true`，队列已关闭或等待时被关闭则返回 `false`。
  `push` 创建操作时就持有参数，执行到 `co_await` 才尝试发送。命名的操作用 `co_await std::move(op)` 消费一次。
- `co_await q.pop()` 返回 `std::optional<T>`。消费者在等待时，生产者直接交付给它。
  生产者在等待时，消费者取走队首后立即把待发值补入队尾。唤醒的协程排入本地 FIFO。
  队列操作复用调用方的协程帧和就绪节点，无需额外的协程帧或 Future 状态。
- 若 T 支持不抛异常的移动赋值，可以用 `int value; while (co_await q.pop(value)) { sum += value; }`
  复用接收对象。成功时返回 `true`，关闭且排空时返回 `false` 并保持对象原值。
  目标对象必须存活到等待完成。这个重载对小整数的收益因编译器而异，见[队列实测](benchmarks/compare/spsc_queue.md)。
- `q.close()` 可重复调用，会唤醒等待者并拒绝后续发送。已接收的数据仍可按 FIFO 取完，关闭且排空后
  `pop()` 返回 `std::nullopt`。任一端提前退出或发生异常时，应在该分片关闭队列，以免另一端一直等待。
  `shutdown()` 等待任务完成，不会自动关闭队列。由 Poller 管理的队列可以在 `poll_phase::draining` 时关闭。
- 在分片上创建的队列须在该分片使用和销毁。分片外创建的队列在首次执行 `co_await` 操作、
  `consume(n)` 或 `close()` 时绑定分片。禁止跨线程并发访问。
  跨分片收发、消费或关闭、同一端重复挂起都会抛出 `std::logic_error`。
  队列不可复制或移动，应保持存活到双方完成，例如上面的 `when_all`。
  队列仍有等待者或使用了分片内存区时，在所属分片以外析构会调用 `std::terminate()`。

#### 零拷贝批量消费

可以把上例的消费者替换为下面的函数。`peek_batch()` 直接返回指向队列元素的 `std::span<T>`，
读完后用同步的 `consume(n)` 析构前 n 个元素并释放槽位。读取批次本身不复制或移动消息。

```cpp
rt::task<int> consume(queue& q) {
    int sum = 0;
    for (;;) {
        auto batch = co_await q.peek_batch();
        if (batch.empty()) {
            co_return sum;
        }
        for (const auto& value : batch) {
            sum += value;
        }
        q.consume(batch.size());
    }
}
```

- 队空时等到第一条消息或关闭。恢复时返回队首的最大连续区间，遇到环尾就停。
  跨环的数据在释放第一段后再次读取。关闭后仍可读完缓冲的消息，关闭且排空时返回空视图。
- 可以分次消费。释放后只可继续访问未消费的后缀。`consume(0)` 不做操作，超过最近一次查看的
  剩余条数会抛出 `std::out_of_range`。再次 `peek_batch()` 刷新可消费范围，成功的单条 `pop` 结束旧视图。
- 视图不拥有内存。持有期间须保证队列存活，并且只有一个消费者。生产者追加消息和 `close()`
  不会改变已返回的视图。队满时，生产者要等到消费者真正释放槽位或队列关闭才能继续。
  如果需要让消息在槽位释放后继续存活，可以先从视图中移走它。
- 连续流量下可以把等待和更新队首的成本分摊到多条消息。容量只有一个槽时，优先用单条 `pop()`。
  不同容量和消息大小的比较见[批量消费实测](benchmarks/compare/spsc_batch.md)。

### 在一个协程帧内组合 Future 和同步计算

如果子函数只等待一个 `rt::future<T>`，之后做同步计算，可以用
[`rt::fuse`](include/okonomiyaki/runtime/fuse.hpp) 让父协程直接等待该 Future。
`scheduler.hpp` 已包含 `fuse.hpp`。

```cpp
#include <okonomiyaki/runtime/scheduler.hpp>

namespace rt = okonomiyaki::runtime;

rt::future<int> io();
int f(int);
int g(int);

auto fn2() {
    return rt::fuse<io>().then<g>();
}

rt::task<int> fn1() {
    auto b = co_await fn2();
    co_return f(b);
}
```

`scheduler.submit(0, fn1)` 在目标分片创建一个根协程。`fn2()` 只构造组合对象，执行到
`co_await` 才调用 `io()`。如果结果尚未就绪，Future 直接登记 `fn1` 为等待者。
结果就绪后在同一个协程帧里依次执行 `g` 和 `f`，中间没有子协程切换或额外的 Future 状态。

在已有协程中直接 `co_await fn2()`。需要独立提交时，在工厂内调用一次 `.as_task()` 创建惰性任务。

```cpp
auto one = scheduler.submit(0, [] { return fn2().as_task(); });
auto both = scheduler.submit(0, [] { return fn2().then<f>().as_task(); });
```

- `fuse` 接受返回 `rt::future<T>` 的无参工厂。已有的 `task` 仍有自己的协程帧。
  工厂若在内部另行提交任务，该任务仍独立执行。
- `.then<g>()` 将函数编码在类型里。工厂和步骤也支持按值保存的闭包，例如
  `rt::fuse([id] { return read(id); }).then([factor](int x) { return x * factor; })`。
  组合对象只能移动，命名后用 `co_await std::move(op)` 消费。按值捕获的数据由等待者持有，
  引用捕获的对象需要保持有效。大捕获和编译器保留的临时副本都会占用帧空间。
- 每步同步消费上一步的值，返回新值或 `void`。若上一步返回 `void`，下一步不接收参数。
  不支持步骤返回引用或继续等待另一个任务。工厂、Future 或步骤抛出异常时跳过后续步骤，
  异常交给当前 `co_await` 或最外层任务。多个等待点、异步分支和独立调度仍可写在普通 `task` 里。

### 用 `when_all` 等待一组任务

`scheduler.hpp` 已包含 [`when_all.hpp`](include/okonomiyaki/runtime/when_all.hpp)。
在 `rt::task` 中可以同时等待惰性任务和已经提交的 Future。

```cpp
rt::task<int> sum(rt::scheduler& scheduler) {
    auto remote = scheduler.submit(1, [] { return increment(19); });
    auto [left, right] = co_await rt::when_all{increment(21), std::move(remote)};
    co_return left + right;
}
```

`when_all` 支持类模板实参推导（CTAD）。**多个输入必须用花括号**，这样
`when_all{a(), b()}` 会先调用 `a()` 再调用 `b()`。圆括号写法 `when_all(a(), b())` 无法编译。
使用[连续帧栈](#按调用链分配协程帧)时，预先创建的栈内任务也要按创建顺序传入。
已命名的任务、Future、容器和等待组都要用 `std::move` 转移所有权。
可以移动构造新的等待组，不能用移动赋值覆盖已有的任务组。

```cpp
auto first = increment(1);
auto second = increment(2);
rt::when_all group{std::move(first), std::move(second)};
auto [a, b] = co_await std::move(group);
```

到 `co_await` 时，本地子任务才一起入队，在当前分片上协作执行。已提交的 Future 继续在原来的
分片推进。组内复用子任务已有的队列节点，等待 Future 时整组只用一个通知节点，
无需为每项再创建 Future 或辅助协程。空组 `when_all{}` 和全部就绪的 Future 直接返回。

| 输入 | 按输入顺序返回的结果 |
| --- | --- |
| 一个或多个 `rt::task<T>` 或 `rt::future<T>`，类型可以不同 | `std::tuple`，其中 `void` 对应 `std::monostate` |
| 同类型的 `std::array` | 等长的 `std::array<T, N>` |
| 同类型的 `std::vector` | `std::vector<T>`，沿用输入的分配器并重绑定到 `T` |
| 其他同类型的右值输入范围 | 构造等待组时将元素移入自有存储，返回 `std::vector<T>` |
| 无参数，或结果类型全部为 `void` | `void` |

成员执行失败时，仍会等其余成员完成，再按输入顺序抛出遇到的第一个异常。组内没有自动取消或
并发数限制。已消费的 `task` 会在整组本地任务入队前报错。已提交的工作不受影响。
本地子帧和 Future 状态由等待操作持有到取完结果，处理大量任务时建议分批等待。
组内相互依赖的 Promise 要显式完成，避免等待其他子帧析构。使用 `this_shard::resource()` 的
PMR 容器和结果都要留在所属分片。

### 跨分片批处理

发起分片从私有内存池分配任务记录。目标分片执行工厂，子协程结束后将同一记录中的工厂
替换成结果或异常。记录随响应返回发起分片，由发起分片发布 Future 的结果并回收任务记录。
两个方向都可以同时发送请求和响应。

同一目标的请求、响应、等待者恢复、内存块归还合计达到 `batch_size` 条时，
发送方一并发布所有目标的待发批次。每轮调度结束时也会发布所有不足一批的消息，
因此逐次 `co_await` 可以正常推进。每个目标在同一次发布中只更新一次唤醒状态，目标线程已休眠
时才调用 `notify_one()`。请让工作线程通过 `co_await` 交还控制权，阻塞线程或忙等
`is_ready()` 可能使未发布的请求或待处理的响应无法推进。

默认阈值为 8。向许多目标轮流发送轻任务时，可试 16 和 32，对比每项任务的唤醒次数、
吞吐和整窗 P99。较大的阈值也可能让最早提交的请求等到本轮结束才发布。
这里的阈值与外部线程调用 `submit_external_batch` 时指定的批量大小相互独立。

`rt::this_shard::transport()` 返回当前分片的累计通信与回收统计。可对比 `requests` 和
`request_batches`、`responses` 和 `response_batches`。
`remote_resumptions` 和 `resumption_batches` 记录恢复等待者的个数和批数，
`remote_frees` 和 `free_batches` 记录归还内存块的个数和批数。
`inbox_admissions` 统计从外部收件箱进入就绪队列的节点数，`inbox_deferrals` 统计
达到接入限额后仍有节点待处理的轮数。`remote_deferrals` 统计需要在下一轮继续收取跨分片消息的
轮询轮数，同一轮有多条链路未取完也只计一次。`future_reclaimed` 和 `frames_reclaimed` 分别统计原分片
实际回收的跨线程归还状态和帧数。`signals` 为跨分片唤醒状态更新次数，`notifications` 为实际通知休眠线程的调用次数。
`future_upstream_allocations` 和 `task_upstream_allocations` 统计两个专用池向本分片补充小块或
直接申请大块的次数。关闭 Future 专用池后其分配计数为零，关闭任务专用池后按请求数统计。
这两项不能用于统计系统堆调用。

### Future 与 Promise

`rt::promise<T>` 和 `rt::future<T>` 面向单生产者、单消费者。共享状态内记录这两方的所有权，
最后释放的一方负责回收。分片内默认从私有池分配状态，外部线程使用普通 `new`。
结果值与异常共用存储。同一 Future 只能选择一种消费方式，因此等待协程和标准 Future
桥接对象也共用一个指针位置。只有显式转换或调用 `share()` 时才创建标准共享状态。

在发起分片直接等待时，本地任务可在队列为空且本轮仍有额度时直接恢复等待者。
跨分片响应先将发起分片上的等待者放到本地 FIFO，随后按本轮就绪额度执行。
发起分片通过未收回复数保证关闭前能处理完所有回包。

本地任务、外部收件箱任务和跨分片回包在尚未注册等待者时，可以用一次 CAS 同时发布结果并将状态所有权
交给 Future。若 Future 先被丢弃，任务完成后自行销毁状态。手动 Promise、超时后再次等待、
跨线程唤醒和标准 Future 转换仍保留独立的引用计数，以保护正在进行的通知。

同一调度器运行期间，其他分片释放的池化块通过 SPSC 批量返回原分片。外部线程、跨调度器或
发送方已确认关闭时，释放方复用原内存块作为节点，使用 CAS 将其压入原分片的原子链表。

工作线程在调度轮次边界检查外部归还链表，通过一次原子交换以 O(1) 时间取走整批。
每轮调度和每次分配 Future 状态各自最多从已接管的私有链表回收 `future_reclaim_budget` 个块。
外部归还和 SPSC 归还共享这个限额，两边都有积压时轮流优先处理。同分片释放直接归还本地池。
本轮中新到的外部归还要等下一轮才能复用，休眠时可以等到下次唤醒或关闭。
长时间持有执行权的任务可用 `co_await rt::this_shard::yield()` 让调度器继续接收归还。

分片退出后，仍在使用的 Future、Promise 或独立分配的惰性协程帧会保留原分片的整份内存区，直到最后一个对象归还。
后续释放者通过 CAS 接管空闲池，同一时间只有一个线程操作分配器，其余线程仍向原子链表归还。
因此 Future 可以在调度器销毁后取回结果，在关闭帧栈时创建的惰性任务也能迁移到其他调度器。

外部提交、归还和接收归还这三条路径均已移除项目内的互斥锁。目标平台需要支持无锁指针原子操作。
`shutdown()` 仍通过 `std::call_once` 协调多个关闭调用，空闲休眠和外部阻塞等待仍可进入系统等待。

每个 promise 只能调用一次 `get_future()`，通过 `set_value` 或 `set_exception` 完成。
提前销毁 promise 会使 future 抛出 `broken_promise`。请勿并发消费同一个 future。
需要和标准库互操作时可以写 `std::future<int> result = scheduler.submit(...);`，
或调用 `result.share()` 获得标准共享 future。转换会消费原 future 并创建标准库共享状态。

### 用 Poller 驱动外部事件

将 `scheduler_options::make_pollers` 设为接收分片编号、返回 `std::vector<rt::poller>` 的可复制工厂。
各分片完成 CPU 和内存策略设置后，在自己的工作线程上并发调用工厂一次。工厂可以使用
`rt::this_shard::id()` 和本地资源。把后端的所有权移入回调，例如下面的 `Backend` 提供
`rt::poll_result poll(rt::poll_phase) noexcept`。

```cpp
#include <okonomiyaki/runtime/scheduler.hpp>

namespace rt = okonomiyaki::runtime;

template <class Backend>
rt::scheduler_options with_poller() {
    rt::scheduler_options options;
    options.make_pollers = [](std::size_t id) {
        std::vector<rt::poller> list;
        if (id == 0) {
            list.emplace_back([source = std::make_unique<Backend>()](rt::poll_phase phase) noexcept {
                return source->poll(phase);
            });
        }
        return list;
    };
    return options;
}
```

- 列表在启动时固定。全部分片初始化成功后才开始轮询。工厂抛异常或列表中有空回调时，
  构造函数会报错，已创建的回调在原分片上销毁。工厂只初始化资源，启动失败时不会调用排空回调。
- 配有 Poller 的分片持续轮询，即使 `spin_limit = 0` 也可能占满一个核心。未设置工厂或返回空列表的
  分片沿用自适应等待。每轮先处理最多 64 条跨分片响应和 64 条请求，再依次调用每个活跃 Poller 一次，
  最后执行最多 64 次本地调度并发布剩余跨分片批次。
- 持续轮询期间，收取跨分片消息也有独立限额。每轮每条请求环、响应环各取至多 16 个批次槽，
  每条溢出链、等待者恢复链、内存归还链各反转至多 512 个节点。未完成的链路会在下一轮继续，
  无需新的通知。整段链表恢复 FIFO 后才能交付，更晚写入的环槽不能越过旧的溢出消息。
  大量集中归还时，首次回收仍需等待整段反转完成。限额按链路计算，活跃发送方数、单个任务和
  回调的执行时间都会影响最长轮询间隔。无 Poller 的分片仍一次收取整份快照。
- 每次调用都要非阻塞，限制单次处理量，并在回调内处理异常。完成事件时调用对应 Promise 的
  `set_value()` 或 `set_exception()`。同分片等待者进入 FIFO，有机会在当轮恢复。
  跨分片恢复沿用原有的 SPSC 批次。

| 阶段 | 回调行为 |
| --- | --- |
| `running` | 有进展返回 `busy`，没有事件返回 `idle`。两种情况下一轮都会继续轮询 |
| `draining` | 首次进入时停止接收新 I/O，继续处理在途操作。即使暂时空闲也要继续返回 `idle`，全部完成后才返回 `drained` |

`shutdown()` 先停止接收新任务，再通知各 Poller 排空。已接收的任务仍可能在排空期间发起 I/O，
后端应立即拒绝这些新操作并向调用方报告错误。返回 `drained` 后不会再调用该 Poller，捕获的资源
会一直保留到分片退出，在分片本地资源和 TLS 仍有效时销毁。返回前须完成或取消所有在途操作，
包括唤醒等待结果的协程。只要还有 Poller 未报告排空，关闭就会继续等待，没有强制超时。

#### 可选的 Mercury 和 SPDK 示例

两个选项默认关闭，可以单独启用。依赖由 pkg-config 查找，非系统安装可通过 `PKG_CONFIG_PATH`
指定包含相应 `.pc` 文件的目录。两个示例都在单个分片上将 41 加一，通过 `co_await` 取得 42，
无需物理 NVMe。

- [Mercury 本机回环](examples/mercury.cpp) 需要带 NA SM 和
  [`HG_Event_progress`、`HG_Event_trigger` 接口](https://github.com/mercury-hpc/mercury/blob/master/src/mercury.h)
  的 Mercury。它通过 `HG_Addr_self` 发起一次 RPC，每轮最多触发 16 个回调。
- [SPDK 内存消息](examples/spdk.cpp) 需要 `spdk_thread`、`spdk_env_dpdk` 和 `spdk_syslibs`。
  示例关闭 PCI 扫描与大页，使用 64 MiB 普通内存。每轮通过
  [SPDK 线程接口](https://spdk.io/doc/thread_8h.html) 调用一次 `spdk_thread_poll(thread, 8, 0)`，
  排空时发送退出消息，确认线程退出后销毁。SPDK 环境和线程库是进程级资源，多分片接入时应统一初始化一次。

```sh
cmake --preset release -B build/events \
    -DOKONOMIYAKI_BUILD_MERCURY_EXAMPLE=ON \
    -DOKONOMIYAKI_BUILD_SPDK_EXAMPLE=ON
cmake --build build/events --target okonomiyaki_mercury okonomiyaki_spdk
ctest --test-dir build/events -L integration --output-on-failure
./build/events/okonomiyaki_mercury
./build/events/okonomiyaki_spdk
```

### 分片配置

```cpp
#include <okonomiyaki/runtime/scheduler.hpp>

void example_placement() {
    namespace rt = okonomiyaki::runtime;
    rt::scheduler_options options;
    options.cpus = {4, 5};
    options.numa_nodes = {0, 0};
    options.prefer_numa_memory = true;
    rt::scheduler scheduler{2, options};
}
```

| 选项 | 默认值 | 作用 |
| --- | ---: | --- |
| `ring_capacity` | 128 | 每条有向环的批次槽数。共 `2 × n × (n - 1)` 条环。设为 0 走多生产者收件箱并关闭跨分片批处理 |
| `batch_size` | 8 | 每个目标的发送阈值，四类消息合计。设为 1 立即逐条发布，0 无效 |
| `inbox_budget` | 16 | 每轮最多接入的外部收件箱节点数，必须大于 0。与每轮 64 次本地调度限额相互独立 |
| `memory_per_shard` | 16 MiB | 每个工作线程预分配的字节数，必须是 4096 的正整数倍 |
| `future_reclaim_budget` | 32 | 每次分配 Future 状态或每轮调度最多回收的跨线程归还状态和帧数，必须大于 0 |
| `pool_future_states` | true | 为分片内的 Future 状态启用独立小块缓存 |
| `pool_remote_tasks` | true | 为发起分片的跨分片任务记录启用独立小块缓存 |
| `spin_limit` | 512 | 无活跃 Poller 时空闲自旋的最大循环次数。短等待命中时增加预算，休眠后减少预算。0 直接进入原子等待 |
| `make_pollers` | 空 | 每分片的外部事件源工厂。返回空列表的分片可休眠 |
| `frames_per_size` | 64 | 每个分片、每种帧大小的缓存上限，0 关闭缓存 |
| `frame_stack_bytes` | 0 | 每条调用链的[连续帧栈](#按调用链分配协程帧)字节数，计入分片预算。0 表示默认关闭 |
| `cpus` | 空 | Linux 下每个分片绑定一个逻辑 CPU，默认沿用允许的 CPU 集合 |
| `numa_nodes` | 空 | Linux 下每个分片限制在指定节点的允许 CPU 上，接收队列在绑定后由工作线程分配 |
| `prefer_numa_memory` | false | 要求设置 `numa_nodes`，通过 [Linux MPOL_PREFERRED](https://man7.org/linux/man-pages/man2/set_mempolicy.2.html) 设置线程首选内存节点，内存不足时允许回退 |

示例中的 CPU 和节点编号需要匹配实际机器。非空映射的长度必须等于分片数。
CPU 和节点过滤取交集，交集为空、系统不支持所请求的操作或内存策略调用被拒绝时，
构造函数会回收已启动线程并报错。默认配置无需绑定或设置系统策略。

选择 CPU 时，先在不同物理核上测量，再加入同核的逻辑 CPU。成对互发和全互发对绑核方式的
敏感度不同，建议固定分片数和 CPU 集合后再比较映射。

普通分片在一轮中收完至少 8 个回复、没有执行本地就绪任务且仍有超过 64 个请求在途时，
若下一轮空闲，会先检查事件标志。标志仍空时，分片最多用现有自旋额度中的 32 次短暂停顿，
再逐次查看标志。这给对端留出连续发布的时间。`spin_limit = 0` 时跳过自旋，持续轮询的分片不走此路径。

`transport_stats` 增加了 `remote_deferrals`，跨分片任务记录的布局也有变化。升级时请同时重新编译库与所有使用方。

## 使用本地内存池

`scheduler{n, options}` 的总预分配容量是 `n × options.memory_per_shard`。每个工作线程完成
CPU 和 NUMA 设置后申请独立内存区，逐页写入以完成首次触页，再运行 Poller 工厂。调度器构造成功时
所有分片都已就绪。线程栈、页描述符、通信队列和启动时的管理对象另计。

```cpp
#include <okonomiyaki/runtime/scheduler.hpp>
#include <vector>

namespace rt = okonomiyaki::runtime;

int main() {
    rt::scheduler_options options;
    options.memory_per_shard = 32 * 1024 * 1024;
    rt::scheduler scheduler{2, options}; // 两份 32 MiB，合计 64 MiB
    auto used = scheduler.submit(0, []() -> rt::task<std::size_t> {
        std::pmr::vector<int> values{rt::this_shard::resource()};
        values.resize(8192);
        co_await rt::this_shard::yield();
        co_return rt::this_shard::memory_stats().used_bytes;
    });
    return used.get() >= 8192 * sizeof(int) ? 0 : 1;
}
```

- 分片内创建的协程帧、Future/Promise 状态、排队任务、跨分片请求记录和显式使用
  `this_shard::resource()` 的 PMR 对象**共用本分片预算**。关闭各项专用缓存仍使用这份预算。
  分配和本地释放只访问当前线程的元数据，无锁、无共享原子计数，不向其他分片借内存。
- **PMR 容器及其内存须在所属分片使用和释放**。需要传递结果时可复制值或移动独立持有数据的对象。
  Future 和独立分配的未启动协程帧由运行时按原分片归还。同调度器正常运行时，跨分片释放复用 N × N SPSC 归还通道。
  通信和 Future 发布仍需要同步。
- 库保留进程全局 `new` 的行为。外部线程创建的任务和状态、普通 STL 容器、
  标准 Future 桥接、异常及第三方库自己的内存管理不受该预算约束。
- **容量不足时**，分配器会清空闲置帧缓存、回收空页并重试。没有合适的连续空间时抛出
  `std::bad_alloc`，不会退回系统堆。提交时分配失败由 `submit` 直接抛出，已接收工厂在目标分片
  创建协程帧失败则通过 Future 传递。大对象和高对齐需求可能因为碎片提前失败。
- 用支持 [`-fcoro-aligned-allocation`](https://releases.llvm.org/21.1.0/tools/clang/docs/ClangCommandLineReference.html#cmdoption-fcoro-aligned-allocation)
  的 Clang 配置本库时，CMake 目标会自动为运行时和使用方启用该选项。分配和回收都按编译器提供的对齐要求
  补齐帧大小，让连续栈和帧缓存遵守相同的对齐规则。
- 跨挂起点保留高对齐局部变量时，建议将对齐要求写在类型上，例如
  `struct alignas(64) buffer { unsigned char bytes[37]; };`。本机 GCC 15.2 的协程中，
  直接对局部数组指定 `alignas(64)` 仍可能得到未对齐的地址。依赖特定对齐时请在目标工具链上检查实际地址。
- `this_shard::memory_stats()` 返回本地快照。`capacity_bytes` 是预分配容量，
  `used_bytes` 和 `peak_used_bytes` 按已分出的页计量，包含缓存。`span_allocations` 为成功分出
  连续页的次数，`allocation_failures` 记录最终失败的请求。

[分片内存区](include/okonomiyaki/memory/shard_resource.hpp)参考 [Seastar 的线程私有页管理与小对象池](https://github.com/scylladb/seastar/blob/e417c0c0ebeb1f0578b1dd5b3dd4f65decff0a4b/src/core/memory.cc)。
小块按大小与对齐要求取较大值，用字节数直接查询编译期生成的只读表，向上取整至 2 的幂，
最大 2048 字节。所有池共用这张约 2 KiB 的表。每个池按尺寸分别记录持有量，
包含使用中、已归还和未发放的块。持有量只在批量补充或归还时变化。
持有量不超过 1024 块时，命中空闲链表只需摘链或挂链。超过该上限时才逐次维护空闲计数。
已归还和未发放的块合计超过 1024 个时，一次归还到剩余 512 个。

超过上限的尺寸类在归还较大的块时，用每组首块保存其余 31 个块的地址。该首块最后取出，
无需为这组地址另行分配。此路径要求块能容纳 32 个指针，64 位环境下从 256 字节开始。
未满页中，64 字节及以上的块用页描述符内的位图标记空闲位置，更小的块使用链表。

补充时优先复用未满页，或一次切出最多 16 KiB，空间紧张时可缩到一页。
新取得的连续空间从末端逐个发放，无需预先写入整条链表。内存压力下各池都会清空缓存，
并将未发放的整页一起归还。大块使用连续的 4 KiB 页，按实际地址满足对齐，释放时合并相邻空闲页。
连续区间缩短或扩展后仍属于原尺寸组时，可以原地更新边界。若某组的第一个区间不够大，
只有确定更大组能容纳请求和最坏情况下的对齐填充时，才跳过该组剩余区间。
这样能避免反复扫描高对齐分配留下的小空洞，同时在空间紧张时仍会完整查找。

默认按实际大小复用协程帧，支持大小为指针宽度整数倍且至多 1024 字节的帧。每种尺寸的第一个缓存块
可直接取用，其余保存在链表中，两者合计受 `frames_per_size` 限制。池内帧的尾部记录负责回收的分片。

### 按调用链分配协程帧

深层嵌套或经常创建大帧时，可以让入口任务从目标分片申请一块定长连续内存。
同一个调度器可以混用两种分配方式，子协程的写法不变。

```cpp
using mode = rt::frame_stack_mode;
rt::scheduler_options options;
options.frame_stack_bytes = 32 * 1024;  // 默认启用，每条链 32 KiB
rt::scheduler scheduler{2, options};
auto run = []() -> rt::task<int> {
    co_return co_await increment(41); // 沿用开头的 increment
};
auto a = scheduler.submit<mode::enabled>(0, run);
auto b = scheduler.submit<mode::disabled>(0, run);
auto c = scheduler.submit(1, run);
int total = a.get() + b.get() + c.get(); // 126
```

| 模板参数 | 本次提交的行为 |
| --- | --- |
| 省略或 `mode::scheduler_default` | 按调度器的 `frame_stack_bytes` 选择。零表示关闭，非零表示启用 |
| `mode::enabled` | 启用连续栈。若 `frame_stack_bytes` 为零，采用 32 KiB 与 `memory_per_shard` 中较小的值 |
| `mode::disabled` | 逐帧分配，按 `frames_per_size` 配置使用缓存 |

每次 `submit` 都独立选择，新提交的根任务不会继承提交者的覆盖值。
`submit_external_batch<mode::enabled>(id, count, factory)` 等批量调用使用同一套规则，批内每个根任务拥有独立的调用链。

**启用连续栈时，栈内帧必须在原调用链上按创建的逆序销毁（LIFO）。** 推荐每条语句直接
`co_await child()` 或 `co_await child().queued()`。需要预先创建多个任务时，可以逆序等待或交给 `when_all`。

```cpp
auto first = increment(1);
auto second = increment(2);
int b = co_await std::move(second); // 先释放栈顶
int a = co_await std::move(first);

auto [x, y] = co_await rt::when_all{increment(3), increment(4)};
auto remote = scheduler.submit(1, [] { return increment(5); });
int z = co_await std::move(remote);
```

- 普通子帧在调用时入栈。移动 `task` 只转移句柄，帧仍在原位置，仍须按创建的逆序销毁。
  所有栈内帧都在尾部用一个指针宽度记录对齐前的栈顶。销毁时立即回退到该位置，连同对齐填充一起收回。
  根任务结束时栈内必须没有存活的帧。
  乱序销毁、跨调用链使用栈内帧或让栈内任务活过根任务都会触发保护。Debug 触发断言，
  定义 `NDEBUG` 后调用 `std::terminate()`。
- `when_all` 接管的栈内帧必须连续占据栈顶，**按创建顺序从早到晚传入**。预先创建的任务也要
  保持这个顺序，包括数组、向量和其他范围里的任务。`std::move` 不会改变帧的位置。
  Future 和独立分配的帧不受这个顺序约束。子任务可以任意顺序完成，等待组按输入顺序取结果，
  再按输入逆序释放任务帧，无需按地址排序。并发分支内部新建的帧走逐帧分配器，
  父协程恢复时继续使用自己的栈。
- `submit` 在目标分片建立独立调用链后才调用工厂。请在工厂内创建入口任务。
  不要捕获当前链上的任务交给另一个根，即使该帧因栈空间不足回退到了池中。
- 需要任意顺序销毁、长期保存或跨线程转移任务时，请让创建它们的根任务使用 `mode::disabled`。
  已创建的任务可以用 `co_await std::move(work)` 等待。
- 第一个能放入栈的帧取得整块栈，通常就是入口帧。容量包含栈头、帧尾记录和对齐填充。
  非零值要能容纳管理信息与最小帧，且不能超过 `memory_per_shard`。
  栈大小达到 8 KiB 时，运行时会错开不同栈的起点，减少入口帧争用同一组
  缓存行。起始填充小于栈容量的 1/8，最多 1984 字节。首帧放不下时会取消这段填充再试。
- 放不下的帧单独走原分配器，后续能放下的帧仍可用栈。整块栈或单帧分配失败时抛出
  `std::bad_alloc`。启用帧缓存时，每个分片额外保留至多一个空闲栈，内存紧张时可回收。
  第一次成功入栈后，整块栈由当前调用链持有，弹空后也可继续使用。调用链结束时才归还整块栈。
  `frames_per_size = 0` 关闭缓存，仍可使用连续栈。
- `rt::this_shard::frame_stats()` 的 `requests` 包括栈内帧。`hits` 和 `cached` 只统计按尺寸
  缓存的命中次数和当前帧数。`stack_allocations` 统计从分片内存区取得整块栈的次数，
  `stack_frames` 统计从栈内分配的帧数，包括放在栈内的入口帧。

同时挂起大量独立任务时，按在途调用链数估算总容量。例如，256 条链各用 32 KiB 栈就占用 8 MiB，
还需为 Future 状态、栈外帧和其他分配留出空间。短调用通常已能命中小帧缓存，建议参考
[帧分配实测](benchmarks/compare/frame_stack.md)，按业务负载复测。升级时请同时重编译运行时和使用方。

### 独立使用内存池

独立使用固定容量分配器时，可直接构造 `okonomiyaki::memory::shard_resource arena{1024 * 1024}`。
也可以使用原有的按需向上游申请内存的 `local_pool_resource`。

```cpp
#include <okonomiyaki/memory/local_pool_resource.hpp>
#include <vector>

void example() {
    okonomiyaki::memory::local_pool_resource pool;
    std::pmr::vector<int> values{&pool};
    values.resize(128);
}
```

内存池按 2 的幂划分大小类别，从 16 KiB 的存储区切出小块，回收后按类别复用。
超过 1024 字节或对齐要求超过 `alignof(std::max_align_t)` 的请求直接交给上游资源。
内存池不提供线程同步。所有使用者归还内存后，可以调用 `release()` 提前释放存储区。

## 集成到其他 CMake 项目

引入源码时使用下面的目标。作为子目录引入时，默认只构建库。

```cmake
add_subdirectory(third_party/okonomiyaki)
target_link_libraries(my_app PRIVATE okonomiyaki::okonomiyaki)
```

也可以安装后使用 CMake 包。

```sh
cmake --preset release
cmake --build --preset release
cmake --install build/release --prefix "$PWD/build/install"
```

将上述安装前缀加入使用方的 `CMAKE_PREFIX_PATH`，然后链接同名目标。

```cmake
find_package(okonomiyaki CONFIG REQUIRED)
target_link_libraries(my_app PRIVATE okonomiyaki::okonomiyaki)
```

## 采样运行中的协程

在 Linux x86-64 上可以按工作线程的用户态 CPU 时间采样。默认将**协程逻辑栈和当前协程的原生函数栈**拼接，
最后保留采样瞬间的指令地址。还可以记录**相邻协程之间的普通函数**。三个 CMake 选项默认都关闭，
业务代码沿用原有调用方式。

```sh
cmake --preset release \
    -DOKONOMIYAKI_ENABLE_COROUTINE_STACK=ON \
    -DOKONOMIYAKI_BUILD_COROUTINE_PROFILER=ON
cmake --build --preset release

tool=./build/release/okonomiyaki_coro_profiler
"$tool" record -p 12345 -F 99 --duration 30
"$tool" script > out.perf
```

把 `12345` 换成正在运行的目标 PID。`record` 将每次采样写进当前目录的二进制文件 `perf.data`。
`script` 可以在目标退出后反复运行，标准输出只包含 [perf script](https://man7.org/linux/man-pages/man1/perf-script.1.html)
格式的文本。采样统计和诊断信息写入标准错误。

- **记录端**需要 Linux 5.17 或更高版本并支持[命名匿名映射](https://man7.org/linux/man-pages/man5/proc_pid_maps.5.html)（`CONFIG_ANON_VMA_NAME`）。
  开启 `OKONOMIYAKI_ENABLE_COROUTINE_STACK` 后，每个工作线程增加一个 4 KiB 映射页，
  每个 `ready_node` 增加一个 8 字节的父指针。建页或命名失败时，调度器启动抛出 `std::system_error`。
  选项改变帧布局，请同时重编库和调用方。CMake 目标及其安装包会传递该编译定义。
  已开启逻辑栈记录的目标可直接采集末端函数栈。运行时无需链接 libbpf 或 libdw。
- **采样端**开启 `OKONOMIYAKI_BUILD_COROUTINE_PROFILER`，需要 pkg-config、libbpf 1.0+、
  [elfutils](https://sourceware.org/elfutils/) 的 libdw 和 libelf 开发包、Linux 用户态头文件、
  带 BPF 后端的 Clang 和 bpftool。BPF 程序嵌入采样器可执行文件。
  可用 `-DOKONOMIYAKI_BPF_CLANG=/path/to/clang` 指定编译器。采集时需要与目标位于同一
  PID 命名空间，能读取其 `/proc` 信息，并有加载 BPF 和[打开 perf 事件](https://man7.org/linux/man-pages/man2/perf_event_open.2.html)
  的权限，通常涉及 [`CAP_BPF` 和 `CAP_PERFMON`](https://man7.org/linux/man-pages/man7/capabilities.7.html)。
- **导出端**的 `script` 调用 `PATH` 中的 Linux `perf` 解析文件和符号，无需加载 BPF 或附加目标。
  `record` 可以独立运行，无需安装 `perf` 命令。

### 采集和离线导出

`-p`（`--pid`）选择目标，`-F`（`--freq`）指定每个分片的频率，默认 99 Hz。
`--duration` 单位为秒，省略时采集到目标退出或按下 Ctrl+C。
`-o`（`--output`）和 `-i`（`--input`）可以指定其他文件名。

```sh
"$tool" record -p 12345 --duration 30 -o run.data
"$tool" script -i run.data --ns > out.perf
perf report --stdio -i run.data --max-stack 633
```

文件采用 Linux 的 [perf.data 格式](https://github.com/torvalds/linux/blob/master/tools/perf/Documentation/perf.data-file-format.txt)，
可以直接交给 `perf script` 和 `perf report`。采集时逐条写入同目录的私有临时文件，正常结束后发布为指定文件。
已有的普通文件会移至同名的 `.old` 备份，覆盖上一次备份。请使用普通文件路径。

每个样本都保留线程名、PID/TID、CPU、时间戳、采样周期和从实际 IP 到根协程的调用链。
默认时间戳显示六位小数，`--ns` 显示九位。`script` 禁用内联展开，栈深上限按 632 个地址和一个用户态标记设置。
地址列沿用本机 `perf` 的显示方式。实测 5.17 显示用户态帧的文件偏移，7.0 显示运行时地址。
文件还记录可执行映射及可读取的 ELF build ID，省去了手动保存 `/proc/<pid>/maps` 的步骤。
文件中没有可执行文件本身。请保留匹配的程序、共享库和调试符号，缺少符号时仍能看到地址，函数名可能显示为 `[unknown]`。

使用 [FlameGraph](https://github.com/brendangregg/FlameGraph/blob/master/stackcollapse-perf.pl)
时，可以先保留 C++ 原始符号，折叠后再解码，避免带空格和括号的函数名被误解析。

```sh
"$tool" script --no-demangle | stackcollapse-perf.pl --tid | c++filt > out.folded
```

这里折叠的权重是 `cpu-clock:u` 的采样周期之和，单位为纳秒。
原来的无子命令用法仍可直接按**样本数**聚合，输出从根到叶的原始地址。此时若要离线符号化，需自行保存目标的映射信息。

```sh
"$tool" --pid 12345 --duration 30 > coroutine.folded
```

### 采样范围

采样器每 250 ms 扫描一次 `/proc/<pid>/maps`，用
`[anon:okonomiyaki.coro.v1.<tid>]` 定位栈顶页，通过
[attach cookie](https://docs.ebpf.io/ebpf-library/libbpf/userspace/bpf_program__attach_perf_event_opts/)
将页地址交给该线程的 BPF 程序。无需解析目标的 TLS 和符号表。两次扫描之间启动又退出的线程可能采不到。

直接等待的子任务、`queued()` 和 `when_all` 的本地子任务都指向等待它们的父协程。
`submit` 总是创建独立的根。等待 Future 或 `yield()` 挂起时保留父链，恢复后继续记录。
Poller、调度循环和空闲时栈顶为空。只采样正在执行的链，不跨 `submit` 追溯提交方。

### 协程与普通函数交替调用

例如，协程 A 通过普通函数 `make_B()` 创建并等待协程 B，B 调用普通函数 `bar()`。

```cpp
rt::task<> B() {
    bar();
    co_return;
}

rt::task<> make_B() {
    return B();
}

rt::task<> A() {
    co_await make_B();
}
```

在 `bar()` 中被采样时，`make_B()` 已经返回。
要保留这一层，请在构建目标程序和运行时库时一同开启 `OKONOMIYAKI_ENABLE_COROUTINE_CALLERS`。
它会自动开启 `OKONOMIYAKI_ENABLE_COROUTINE_STACK`。采样器会自动识别两种记录格式。

```sh
cmake --preset release -B build/coro-callers \
    -DOKONOMIYAKI_ENABLE_COROUTINE_CALLERS=ON \
    -DOKONOMIYAKI_BUILD_COROUTINE_PROFILER=ON
cmake --build build/coro-callers
tool=./build/coro-callers/okonomiyaki_coro_profiler
"$tool" record -p 12345 --duration 30
"$tool" script > out.perf
```

| 目标程序的记录选项 | 采样结果从根到叶的顺序（符号化后） |
| --- | --- |
| `STACK` | A → B → bar |
| `CALLERS` | A → make_B → B → bar |
| 任一选项，采样时指定 `--coroutine-only` | A → B → bar |

`script` 按照 perf 的惯例**从叶到根**输出。上表第二行的一条样本如下，示例缩短了可执行文件路径。

```text
example  825777/825778  [008] 150430.423603:   10101010 cpu-clock:u:
	    560c05080432 bar()+0x32 (/opt/example)
	    560c05080a80 B() [clone .resume]+0x0 (/opt/example)
	    560c050805cd make_B()+0xd (/opt/example)
	    560c05080b90 A() [clone .resume]+0x0 (/opt/example)
```

四个地址依次为 `bar()` 内的实际 IP、B 的恢复函数入口、`make_B()` 内的调用点和 A 的恢复函数入口。
如果 `bar()` 又调用了 `baz()`，在 `baz()` 内采样时，前两种模式都会保留 `bar()` 内的调用点。
采集时指定 `record --coroutine-only` 仅保留协程入口和 `baz()` 内的实际 IP。

开启 `CALLERS` 后，每个子任务在创建时沿帧指针保存最多 8 个中间调用点。即使延迟等待或经过
`yield()`、`queued()`、`when_all`，只要创建者就是实际等待它的父协程，仍可逐段拼接。
任务交给另一个协程等待时，采样器跳过原创建者的调用点。帧地址复用时通过创建者编号区分。
上限为 64 个协程、相邻协程间各 8 个调用点、末端 64 个原生帧（含实际 IP），合计 632 个地址。

**建议仅在诊断构建中开启 `CALLERS`。** 相比只开启 `STACK`，每个任务增加 88 字节的记录。
CMake 目标会向 GCC 和 Clang 的 C++ 调用方传递 `-fno-inline -fno-omit-frame-pointer`，
Clang 还会收到 `-fno-optimize-sibling-calls`。GCC 下允许在调度器头文件内继续内联运行时辅助函数。
这些设置也影响业务代码的优化，具体成本见[开销实测](benchmarks/compare/coroutine_stack.md)。
请重编涉及调用链的库和程序。强制内联、尾调用优化或缺少帧指针的中间函数可能无法还原。
`--coroutine-only` 只改变采样行为，运行时仍会按编译选项进行记录。

### 原生回溯与诊断

默认模式在同一次采样中保存寄存器和最多 16 KiB 的用户栈。快照从栈指针下方 128 字节的
[x86-64 红区](https://gcc.gnu.org/onlinedocs/gcc/x86-Options.html)开始，覆盖函数返回时仍可能用到的寄存器备份。
采样器用 libdw 按 ELF 展开信息回溯，直到当前协程的恢复函数。
普通调用的返回地址减一以定位调用点，实际 IP 保持原值。
采样器不会暂停目标，寄存器和栈内存不会写到输出。需要能读取对应的可执行文件和共享库，
并保留常规 x86-64 `.eh_frame` 展开信息。采样器优先使用 `.eh_frame_hdr` 索引，
完全静态链接等场景缺少索引时会从 `.eh_frame` 构建索引。末端函数栈回溯允许省略帧指针。
内联或尾调用优化消除的原生帧无法还原。

采样端按 GCC 和 [Clang 的帧布局](https://llvm.org/docs/Coroutines.html)
读取帧首个指针。PIE、共享库和已 strip 的程序都可以采样。

标准错误报告附加的线程、有效样本数和跳过的空栈数。

- 协程链读取失败（`read_errors`）、结束阶段恢复入口已清空（`no_resume`）、协程超过 64 层
  （`too_deep`）和环形缓冲区已满（`ring_full`）分别计数，整条样本丢弃。`record` 会将这四项之和
  写入文件，供 `perf report` 显示为 `Total Lost Samples`。空闲样本和保留了部分栈的样本不计入丢样。
- `native_joined` 统计从普通函数回溯到当前协程的样本。采样点就在协程本体内时无需拼接。
  无法确认拼接位置（`native_missed`）或原生栈超过 64 层（`native_too_deep`，含实际 IP）时，
  保留完整协程链、已确认的中间调用点和实际 IP。协程刚切换、缺少展开信息或调用链超出栈快照时
  都可能出现 `native_missed`。
- 收到含创建记录的样本后，`callers_joined`、`callers_missed`、`callers_too_deep` 分别统计
  成功拼接、无法确认和超过 8 层的中间函数段数。一次采样可以包含多段。失败时仅跳过对应段，
  直接等待且没有中间函数的调用不计入这三项。

同时构建记录端和采样器后，可运行 `ctest --test-dir build/coro-callers -R '^coroutine_'`，
或将构建目录换成上面的 `build/release`。其中运行时测试无需特权。
检测到 Python 3、`nm` 和 `strip` 时还会注册真实采样测试，缺少 BPF 或 perf 事件权限时会标记为跳过。
测试会独立解析二进制样本，检测到 `perf` 命令时还会逐帧核对离线导出的文本。

## 测试和微基准

将快速开始中配置、构建和测试命令的 `debug` 替换成对应预设即可。

| 预设 | 用途 |
| --- | --- |
| `debug` | 日常开发与 CTest |
| `release` | 优化构建，额外生成 `build/release/okonomiyaki_bench` |
| `asan` | AddressSanitizer 和 UndefinedBehaviorSanitizer |
| `tsan` | ThreadSanitizer |

检查器预设需要编译器和系统提供相应的运行库。微基准测量 64 字节内存的分配与回收、
单协程让出与恢复、单生产者向两个分片逐项提交和每批提交 16 个空任务的平均耗时。建议在相同机器和负载下
重复运行 `./build/release/okonomiyaki_bench` 比较改动。

用 [多目标基准](benchmarks/fanout.cpp) 测量跨分片发送阈值。首个参数是 `batch_size`，
后续每个 CPU 编号对应一个分片，省略全部 CPU 编号时使用 4 个未绑核的分片。
每个分片预热 8,192 项，随后每窗向其他分片轮流提交 64 项并校验结果。
吞吐从放行驱动协程计到最后一个驱动完成，可用 `tasks × 10⁹ / elapsed_ns` 换算为每秒任务数。
独立的第二遍计时汇总所有驱动的整窗 P50、P99，单位为纳秒。
详见[跨分片回包、轮询间隔与稀疏通信实测](benchmarks/compare/transport.md)。

```sh
for batch in 8 16 32
do
    ./build/release/okonomiyaki_fanout "$batch" 0 1 2 3
done
ctest --preset release -R "future|transport|budgets|poller"
```

`ctest --preset release -R "memory|arena|frame_stack|worker_heap"` 检查分片容量、对齐、回收、跨线程生命期和
Linux 工作线程的全局 `new` 调用。`./build/release/okonomiyaki_memory 4` 输出不同大小、对齐和
批量下每次分配加释放的耗时，包括单页空洞、超过缓存上限和乱序释放。
详见[调度与分配实测](benchmarks/compare/runtime-hot.md)和[引入预分配时的对照](benchmarks/compare/memory.md)。

`okonomiyaki_frame_stack [cpu [stack_bytes]]` 交替测量按尺寸缓存与连续栈，基准默认使用 32 KiB 栈。
`nested` 在同一入口内重复调用，`submit` 每次向本分片提交一条新调用链并等待结果。
两组均在预热后计时，输出每层调用的平均耗时、帧请求、按尺寸缓存命中和栈内分配次数。
详见[帧分配实测与复现命令](benchmarks/compare/frame_stack.md)。

`ctest --preset release -R poller` 检查轮询、公平性、排空和启动回滚。
`./build/release/okonomiyaki_poller 4` 将分片固定到 CPU 4，省略参数可取消绑核。
输出 1、2、4、8 个 Poller 下的平均空轮耗时，以及从第一个模拟事件源调用 `set_value()`
到同分片等待者恢复的 P50、P99。时间包含时钟读取开销，外部 RPC 或设备处理时间另计。
详见[分片 Poller 与调度开销实测](benchmarks/compare/poller.md)。

`./build/release/okonomiyaki_backlog 3 4` 将发送方和接收方分别绑定到 CPU 3、4，省略两个参数可取消绑核。
[积压基准](benchmarks/backlog.cpp)在接收方恢复执行时开始计时，输出首次轮询、首次进展、
最长轮询间隔、目标排空时间和延后收取的轮数。时间单位为纳秒。`requests` 的首次进展指首个任务开始，
`returns` 则指回调首次观察到归还块已被回收。目标排空时间不包含等待全部响应返回的时间。

[单协程让出与外部批量发布实测](benchmarks/compare/coherence.md)记录了指令布局、队尾重试和跨生产者链接。
升级时请一并重编译库和调用方。在 Linux 上用 `release` 预设构建后，可以按下例比较逐个提交和每批 16 个任务。
首个参数为批量大小，0 代表逐个提交。后八个参数依次是四个外部线程和四个工作线程的 CPU 编号，
请按机器拓扑选择不同的物理核心。

```sh
./build/release/okonomiyaki_external 0 0 1 2 3 4 5 6 7
./build/release/okonomiyaki_external 16 0 1 2 3 4 5 6 7
ctest --preset release -R batch
```

[单分片轮转和 Future 所有权交接实测](benchmarks/compare/review.md)对比了批量提交、混合负载的本地恢复间隔、
不同在途任务数下的外部往返和任务记录的实际分配量。内部对象布局有变更，升级时请一并重编译库和使用方。

[移除外部提交与回收互斥锁的实测](benchmarks/compare/ingress.md)包含锁调用计数、吞吐量、
单分片调度与混合负载下的恢复间隔。`ctest --preset release -R ingress` 可单独验证并发交接。

[外部收件箱与 Future 回收限额实测](benchmarks/compare/budgets.md)记录了混合负载下的本地恢复间隔、
集中归还后的第一次分配以及纯本地调度对照。`ctest --preset release -R budgets` 可单独验证限额行为。

[单分片热点与 SPSC 实测](benchmarks/compare/hot.md)提供普通调用、分片内调度、跨分片往返和
帧缓存容量对照。Linux 下可运行以下命令，数字为工作线程绑定的 CPU 编号。默认构建不依赖分析工具。

```sh
bash benchmarks/compare/profile.sh perf 2
bash benchmarks/compare/profile.sh callgrind 2
```

`okonomiyaki_calls` 使用独立编译的普通函数作为基准，测量直接等待子协程、FIFO 排队、让出和
提交的开销。以下命令输出纳秒数与相对普通函数的耗时倍数，详见[函数调用基准报告](benchmarks/compare/calls.md)。

```sh
python3 benchmarks/compare/local.py build/release/okonomiyaki_calls --cpu 2 --rounds 32 --output build/calls.csv
```

`./build/release/okonomiyaki_local` 在单个分片内测量协程切换、子任务调用、Future 恢复和不同窗口的
本地提交，也输出帧请求与未命中次数。可以用以下命令重复运行，`--cpu 2` 可省略或按实际机器调整。
详见[分片内调度三阶段实测](benchmarks/compare/local.md)。

```sh
python3 benchmarks/compare/local.py build/release/okonomiyaki_local --cpu 2 --rounds 15 --output build/local.csv
```

`okonomiyaki_ready [cpu]` 测量按帧分配顺序和打乱顺序入队时每次让出的平均耗时。
配置时加 `-DOKONOMIYAKI_ENABLE_SCHEDULER_PREFETCH=ON` 可在执行当前任务前预取就绪队列、
跨分片请求和回包队列的下一节点。默认关闭。大规模乱序轮转受益，小队列可能变慢，
详见[调度链表预取实测与复现命令](benchmarks/compare/prefetch.md)。

[批量等待基准](benchmarks/when_all.cpp) 对比同分片的三种方式。`loop` 先提交整组再逐项等待，
`futures` 对同一批提交使用 `when_all`，`tasks` 直接聚合本地任务。每项耗时包含任务创建、
调度和取回结果。窗口为 2 或 64，带 `yield` 的每个子任务会让出一次。
详见[批量等待实测](benchmarks/compare/when_all.md)。

```sh
python3 benchmarks/compare/local.py build/release/okonomiyaki_when_all --cpu 2 --rounds 15 --output build/when_all.csv
```

`okonomiyaki_spsc_queue [cpu [workload [messages]]]` 测量同分片队列的一次完整收发。
每条消息都计入发送、消费和结果校验。可单独测量满队列发送、空队列交付和不同容量的连续传输。
详见[单条收发优化](benchmarks/compare/spsc_queue.md)和[零拷贝批量消费](benchmarks/compare/spsc_batch.md)。

```sh
python3 benchmarks/compare/local.py build/release/okonomiyaki_spsc_queue --cpu 2 --rounds 32 --output build/spsc.csv
build/release/okonomiyaki_spsc_queue 2 batch_64 1048576
```

`./build/release/okonomiyaki_paths` 分别禁用 SPSC、帧缓存或工作线程自旋，测量嵌套协程
和分片间往返。也可以传入两个允许的 CPU 编号，例如 `./build/release/okonomiyaki_paths 4 5`。
加上 `--transport` 可单独核对批次数、唤醒状态更新和上游内存分配，例如
`./build/release/okonomiyaki_paths --transport 4 5`。见[首轮运行时改造实测](benchmarks/compare/runtime.md)。

[跨库协程调度基准](benchmarks/compare/README.md)在相同的绑核配置下对比 Okonomiyaki、
Seastar、Boost.Asio、libcoro 和 concurrencpp，测量[本地让出、外部线程往返和批量吞吐](benchmarks/compare/results/batch-schedulers.csv)。
另有[分片间通信测试](benchmarks/compare/results/batched.csv)，比较改造前后的 Okonomiyaki 和 Seastar
每批 1 至 128 个请求的摊销耗时。基准使用独立的 CMake 工程，Seastar 可选，主库不依赖这些第三方库。
