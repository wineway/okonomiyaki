# okonomiyaki

一个面向高性能应用的 C++26 基础库。当前提供按分片运行的协程调度器、外部事件 Poller 和兼容
`std::pmr` 的单线程内存池。运行时只依赖 C++ 标准库和系统线程库。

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
跨分片恢复等待者和归还 Future 内存块各用一条按批传输的 SPSC 链表。环满后，新批次按序进入
独立的 SPSC 溢出链表，接收方先取环内消息，再接管溢出批次。每条队列内保持 FIFO，不同队列间没有
全局顺序保证。外部线程和跨调度器投递使用多生产者收件箱。

每个分片的外部收件箱是一条多生产者、单消费者（MPSC）队列。生产者用 CAS 在队尾预留位置，
再发布指向新节点的链接。队列从空变为非空时通知分片。若生产者在这两步之间被抢占，
后续节点会等它完成发布，分片可以继续执行本地任务。缺失的链接补齐时会再次通知分片。
关闭时，分片等待已接收的任务和已挂起的协程处理完毕，再用同一个队尾指针封闭空队列。

工作线程每轮最多按 FIFO 取出 `inbox_budget` 个节点，剩余节点下一轮继续处理。
通过收件箱恢复的等待者计入同一限额。外部队列和唤醒标志各自按 64 字节对齐。
本地就绪队列仍使用普通指针，节点进入外部收件箱时才将同一块存储用作原子链接。
`inbox_budget` 控制接入速度，不限制提交总数或提供背压，也不改变分片内直接提交和默认 SPSC 通信。

- `scheduler{n}` 启动 `n` 个分片，编号从 0 开始。`this_shard::id()` 返回当前编号。
- `submit(id, factory)` 在目标分片调用工厂，并让工厂及其值捕获存活到协程结束。
  也可以用 `submit(id, increment(41))` 提交已创建的惰性任务。带捕获的协程
  lambda 应直接作为工厂传入，避免临时闭包提前销毁。
- `task<T>` 支持值和 `void`，只能移动和消费一次。使用 `co_await` 等待子任务或
  `rt::future<T>`，使用 `co_await rt::this_shard::yield()` 将当前协程放到本分片队尾。
- `submit` 返回 `rt::future<T>`。在协程中使用 `co_await scheduler.submit(...)`
  或 `co_await std::move(result)`，完成后回到原分片。工作线程阻塞等待未完成的
  `rt::future` 会抛出 `std::logic_error`。调度器外可使用 `get()`、`wait()`、
  `wait_for()` 或 `wait_until()`。异常由 `get()` 或 `co_await` 重新抛出。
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

### 分片内调度

| 使用场景 | 调用示例 | 顺序与所有权 |
| --- | --- | --- |
| 直接调用子协程 | `co_await increment(41)` | 直接进入子协程，完成后切回父协程 |
| 在当前分片排队并立即等待 | `co_await increment(41).queued()` | 子协程启动和父协程恢复都遵守 FIFO，父协程持有子帧 |
| 独立投递、批量提交或跨分片 | `auto f = scheduler.submit(id, increment(41));` | 调度器持有任务，结果可用 Future 稍后读取 |

前两种调用都无需 Future。`queued()` 消费一个右值任务，等到 `co_await` 时才排队。
对于已经命名的任务，可写 `co_await std::move(work).queued()`。子任务属于当前工作的一部分，
关闭期间仍可完成。需要让多个任务独立推进时，先调用多次 `submit`，再分别等待结果。

同分片和外部线程的 `submit(id, factory)` 将工厂、队列节点和 Future 状态放进一次分配中。工厂排到队首
时才创建业务协程，结束时直接交付结果或异常。即使提前丢弃 Future，已接收的任务仍会执行。
需要析构的捕获对象在任务结束后释放。平凡可析构的工厂直接内嵌在任务记录中，省去额外的存活标记。
存放工厂的空间随共享状态回收。传入预建 `task` 时，业务帧已经存在。

`yield()` 始终挂起当前协程。若队首已有可恢复的协程，运行时可以直接把执行权交给它。
队列为空时可以转回当前协程。两种方式都计入每轮 64 次的本地调度限额，避免推迟处理收件箱和
跨分片消息。本地 FIFO 轮转时用队尾指针确定最后一个节点，避免反复清空和重写队尾链接。
这个限额只约束调度次数，长时间计算的任务仍需要主动让出执行权。

### 跨分片批处理

发起分片从私有内存池分配任务记录。目标分片执行工厂，子协程结束后将同一记录中的工厂
替换成结果或异常。记录随响应返回发起分片，由发起分片完成 Promise 并回收任务记录。
两个方向都可以同时发送请求和响应。

同一目标的请求、响应、等待者恢复、内存块归还合计达到 `batch_size` 条时发布待发批次。每轮调度结束时也会发布所有不足一批的消息，
因此逐次 `co_await` 可以正常推进。每个目标在同一次发布中只更新一次唤醒状态，目标线程已休眠
时才调用 `notify_one()`。请让工作线程通过 `co_await` 交还控制权，阻塞线程或忙等
`is_ready()` 可能使未发布的请求或待处理的响应无法推进。

`rt::this_shard::transport()` 返回当前分片的累计通信与回收统计。可对比 `requests` 和
`request_batches`、`responses` 和 `response_batches`。
`remote_resumptions` 和 `resumption_batches` 记录恢复等待者的个数和批数，
`remote_frees` 和 `free_batches` 记录归还内存块的个数和批数。
`inbox_admissions` 统计从外部收件箱进入就绪队列的节点数，`inbox_deferrals` 统计
达到接入限额后仍有节点待处理的轮数。`future_reclaimed` 统计原分片实际回收的
外部和跨分片归还块数，不含分片直接释放的块。
`signals` 为跨分片唤醒状态更新次数，
`notifications` 为实际通知休眠线程的调用次数。内存统计仅覆盖分片内 Future 池和跨分片任务
记录，关闭 Future 池时对应的分配和回收计数为零。

### Future 与 Promise

`rt::promise<T>` 和 `rt::future<T>` 面向单生产者、单消费者。共享状态内记录这两方的所有权，
最后释放的一方负责回收。分片内默认从私有池分配状态，外部线程使用普通 `new`。

本地和外部收件箱提交的任务在尚未注册等待者时，可以用一次 CAS 同时发布结果并将状态所有权
交给 Future。若 Future 先被丢弃，任务完成后自行销毁状态。手动 Promise、超时后再次等待、
跨线程唤醒和标准 Future 转换仍保留独立的引用计数，以保护正在进行的通知。

同一调度器运行期间，其他分片释放的池化块通过 SPSC 批量返回原分片。外部线程、跨调度器或
发送方已确认关闭时，释放方复用原内存块作为节点，使用 CAS 将其压入原分片的原子链表。

原分片通过一次原子交换以 O(1) 时间取走整批外部归还。每次分配和每轮调度的回收步骤
各自最多处理 `future_reclaim_budget` 个块。外部归还与 SPSC 归还共享这个限额，
两边都有积压时轮流优先处理，即使限额为 1 也能轮到两边。同分片释放仍直接归还本地池。
较小的限额可缩短单次回收耗时，也可能延后内存复用。未触发下一次分配的外部归还可留到
关闭时清理。分片退出后，若仍有 Future 存活，内存池会保留到最后一个状态释放。
后续释放者通过 CAS 接管空闲池，同一时间只有一个线程操作分配器，其余线程仍向原子链表归还。
因此 Future 可以移出分片，也可以在调度器销毁后取回结果。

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
  分片沿用自适应等待。每轮先处理跨分片响应和请求，再依次调用每个活跃 Poller 一次，
  最后执行最多 64 次本地调度并发布剩余跨分片批次。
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
| `future_reclaim_budget` | 32 | 每次分配或每轮回收步骤最多处理的归还块数，必须大于 0 |
| `pool_future_states` | true | 复用分片内创建的 Future 共享状态所需的内存 |
| `pool_remote_tasks` | true | 从发起分片的 16 KiB 存储区中批量分配跨分片任务记录 |
| `spin_limit` | 512 | 无活跃 Poller 时空闲自旋的最大循环次数。短等待命中时增加预算，休眠后减少预算。0 直接进入原子等待 |
| `make_pollers` | 空 | 每分片的外部事件源工厂。返回空列表的分片可休眠 |
| `frames_per_size` | 64 | 每个分片、每种帧大小的缓存上限，0 关闭缓存 |
| `cpus` | 空 | Linux 下每个分片绑定一个逻辑 CPU，默认沿用允许的 CPU 集合 |
| `numa_nodes` | 空 | Linux 下每个分片限制在指定节点的允许 CPU 上，接收队列在绑定后由工作线程分配 |
| `prefer_numa_memory` | false | 要求设置 `numa_nodes`，通过 [Linux MPOL_PREFERRED](https://man7.org/linux/man-pages/man2/set_mempolicy.2.html) 设置线程首选内存节点，内存不足时允许回退 |

示例中的 CPU 和节点编号需要匹配实际机器。非空映射的长度必须等于分片数。
CPU 和节点过滤取交集，交集为空、系统不支持所请求的操作或内存策略调用被拒绝时，
构造函数会回收已启动线程并报错。默认配置无需绑定或设置系统策略。

Poller 支持改变了 `scheduler_options` 和 `scheduler` 的二进制布局，
升级时需同时重新编译库与调用方。

## 使用本地内存池

在协程中把 `rt::this_shard::resource()` 传给 `std::pmr` 容器即可。
容器及其内存必须在所属分片上使用和释放。跨分片传递数据时，请移动独立拥有数据的对象
或复制结果值。

协程帧使用独立缓存。工作线程回收按指针大小对齐、至多 1024 字节的常规帧，按实际大小
复用。每种尺寸的第一个缓存块可直接取用，其余保存在链表中，两者合计受 `frames_per_size` 限制。
默认按一轮 64 次调度配置，随实际使用按需增长。若更看重常驻内存，可将上限调回 16。
每块内存都可以独立释放，因此未启动的任务可以移动到其他线程，或在原调度器退出后销毁。
`rt::this_shard::frame_stats()` 提供本分片的请求次数、命中次数和当前缓存数量。

内存池也可以脱离调度器单独使用。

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

## 测试和微基准

将快速开始中配置、构建和测试命令的 `debug` 替换成对应预设即可。

| 预设 | 用途 |
| --- | --- |
| `debug` | 日常开发与 CTest |
| `release` | 优化构建，额外生成 `build/release/okonomiyaki_bench` |
| `asan` | AddressSanitizer 和 UndefinedBehaviorSanitizer |
| `tsan` | ThreadSanitizer |

检查器预设需要编译器和系统提供相应的运行库。微基准测量 64 字节内存的分配与回收、
单协程让出与恢复、单生产者向两个分片批量提交空任务的平均耗时。建议在相同机器和负载下
重复运行 `./build/release/okonomiyaki_bench` 比较改动。

`ctest --preset release -R poller` 检查轮询、公平性、排空和启动回滚。
`./build/release/okonomiyaki_poller 4` 将分片固定到 CPU 4，省略参数可取消绑核。
输出 1、2、4、8 个 Poller 下的平均空轮耗时，以及从第一个模拟事件源调用 `set_value()`
到同分片等待者恢复的 P50、P99。时间包含时钟读取开销，外部 RPC 或设备处理时间另计。
详见[分片 Poller 与调度开销实测](benchmarks/compare/poller.md)。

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

`./build/release/okonomiyaki_paths` 分别禁用 SPSC、帧缓存或工作线程自旋，测量嵌套协程
和分片间往返。也可以传入两个允许的 CPU 编号，例如 `./build/release/okonomiyaki_paths 4 5`。
加上 `--transport` 可单独核对批次数、唤醒状态更新和上游内存分配，例如
`./build/release/okonomiyaki_paths --transport 4 5`。见[首轮运行时改造实测](benchmarks/compare/runtime.md)。

[跨库协程调度基准](benchmarks/compare/README.md)在相同的绑核配置下对比 Okonomiyaki、
Seastar、Boost.Asio、libcoro 和 concurrencpp，测量[本地让出、外部线程往返和批量吞吐](benchmarks/compare/results/batch-schedulers.csv)。
另有[分片间通信测试](benchmarks/compare/results/batched.csv)，比较改造前后的 Okonomiyaki 和 Seastar
每批 1 至 128 个请求的摊销耗时。基准使用独立的 CMake 工程，Seastar 可选，主库不依赖这些第三方库。
