# C++ 协程调度器性能对比（改造前）

**本机测试中，Okonomiyaki 在分片内频繁让出时开销最低，concurrencpp 的跨线程空任务往返和批量吞吐领先。** 单生产者向单工作线程批量提交时，两者的吞吐排名在每个任务让出 16 次和 32 次这两个测点之间发生变化。

所有数字来自[同一台机器的 15 轮实测](results/i7-11700t.csv)。比较的是四种固定线程配置下的协程让出、提交和取回结果。没有测网络、磁盘、定时器、取消、业务计算或通用线程池的负载均衡。

## 分片内让出与跨线程往返

下表时间越低越好。本地让出一列是同一工作线程上每次重新排队和恢复的平均耗时。往返一列包含生产线程创建并提交任务、工作线程执行、生产线程取回结果的全过程。

| 实现 | 单协程让出 ns | 64 个协程轮转 ns | 往返 P50 µs | 往返 P99 µs | 每次往返的主动线程切换 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Okonomiyaki | **5.07** | **4.64** | 3.979 | 17.223 | 2.000 |
| Boost.Asio | 27.80 | 26.16 | 4.776 | 17.648 | 2.000 |
| libcoro | 47.29 | 45.73 | 4.577 | 17.944 | 2.000 |
| concurrencpp | 26.91 | 23.93 | **0.713** | **1.153** | 0.008 |
| concurrencpp 对照组 | 27.01 | 24.47 | 2.534 | 10.232 | 0.843 |

64 个协程轮转时，Okonomiyaki 每次让出的耗时约为 concurrencpp 的 1/5.2、Boost.Asio 的 1/5.6、libcoro 的 1/9.8。Okonomiyaki 的[就绪队列](../../src/scheduler.cpp)由工作线程独占，协程帧自带链表节点，重新排队无需申请节点或锁住收件箱。

跨线程往返的结果不同。concurrencpp 对照组保留同一个执行器和重新排队操作，将原生 `result<T>` 换成 `null_result` 加显式 `std::promise<T>` 和 `std::future<T>`。P50 从 0.713 µs 上升至 2.534 µs，主动线程切换也增多。这个对照同时改变了协程返回类型、结果存储、分配和等待方式，不能将全部差距归因于某一个操作。Okonomiyaki 的 P50 仍是 3.979 µs，后续值得分别测量结果传递和空闲线程唤醒。

## 空任务批量吞吐

单位为百万任务/秒，越高越好。每个任务只返回编号。单生产者向 4 个工作线程轮询提交时，四个库都比只投给一个工作线程慢。增加工作线程并未提升这个单生产者负载的吞吐量。

| 实现 | 1 发 1 收 | 1 发 4 收轮询 | 4 发 4 收轮询 | 4 发 4 收固定配对 |
| --- | ---: | ---: | ---: | ---: |
| Okonomiyaki | 1.263 | 0.965 | 3.591 | 3.974 |
| Boost.Asio | 0.512 | 0.432 | 1.371 | 1.621 |
| libcoro | 0.875 | 0.718 | 2.387 | 2.672 |
| concurrencpp | **2.832** | **1.713** | **4.893** | **8.246** |
| concurrencpp 对照组 | 1.225 | 0.842 | 3.376 | 3.572 |

4 个生产者轮询投递时，每个工作线程都会从所有生产者接收消息。改为一对一固定路由后，Okonomiyaki 吞吐从 359 万提高到 397 万任务/秒，提升约 11%。生产者和工作线程始终位于不同物理核。

## 每个任务的让出次数如何影响吞吐

以下是一个生产者向一个工作线程批量提交的结果，单位为百万任务/秒。每次 `yield` 都将当前协程重新排队。其他工作量仅包含传递和核对任务编号。

| 每任务让出次数 | Okonomiyaki | Boost.Asio | libcoro | concurrencpp | concurrencpp 对照组 |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 1.263 | 0.512 | 0.875 | **2.832** | 1.225 |
| 1 | 1.291 | 0.498 | 0.894 | **4.348** | 1.257 |
| 4 | 1.273 | 0.522 | 0.860 | **5.283** | 1.280 |
| 16 | 1.309 | 0.477 | 0.579 | **2.137** | 0.935 |
| 32 | **1.249** | 0.406 | 0.410 | 1.146 | 0.707 |
| 64 | **1.073** | 0.297 | 0.254 | 0.617 | 0.461 |

生产与消费可以重叠，队列积压程度和批次内等待时间也会变化，因此吞吐不一定随让出次数单调下降。32 次是本次测试中首次观测到 Okonomiyaki 领先的测点。不能据此推断其他应用的临界值。

## 实现和测量方法

| 实现 | 单个分片的执行方式 | 重新排队 | 取结果 |
| --- | --- | --- | --- |
| [Okonomiyaki 0.1.0](../../include/okonomiyaki/runtime/scheduler.hpp) | `scheduler::submit` | `this_shard::yield()` | `std::future` |
| [Boost.Asio](https://www.boost.org/latest/doc/html/boost_asio/overview/composition/cpp20_coroutines.html) 1.38.0，Boost 1.90.0 | `io_context{1}` 和 `co_spawn`，使用具体执行器类型 | [`post(deferred)`](https://www.boost.org/doc/libs/latest/doc/html/boost_asio/reference/post.html) | `use_future` |
| [libcoro v0.17.0](https://github.com/jbaldwin/libcoro/blob/v0.17.0/include/coro/thread_pool.hpp) | 单线程 `thread_pool` 和 `spawn_detached` | `pool.yield()` | 显式 `std::promise` 返回 future |
| [concurrencpp v.0.1.7](https://github.com/David-Haim/concurrencpp/tree/v.0.1.7) | `worker_thread_executor` 和 `executor_tag` | [`resume_on`](https://github.com/David-Haim/concurrencpp#resume_on-function) | 原生 `result` 或对照组 future |

- **环境**　Intel Core i7-11700T，8 个物理核，Ubuntu 26.04，GCC 15.2，CMake 4.2.3。全部使用 `-std=c++26 -O3 -DNDEBUG -g`。CPU 频率由系统管理。生产者固定到 CPU 0–3，工作线程固定到 CPU 4–7，各占一个物理核。
- **拓扑**　每个进程创建 4 个独立的单线程执行单元。单工作线程场景只投递给第一个，其余空闲。通过各库公开接口提供等价的分片路由，未使用工作窃取。libcoro 为了允许外部线程取回结果增加了 promise，其成本计入往返和吞吐。
- **预热与采样**　每个实现每轮独立启动一个进程，轮换运行顺序。每个工作线程预热 50,000 次让出，再预热 1,000 次单任务往返。表中取 15 轮的中位数，P50 和 P99 分别先在每轮内计算。计时使用 `std::chrono::steady_clock`。每个任务的结果都经过核对。
- **本地让出**　先阻塞目标线程并提交全部协程，从放行到收齐结果计时。单协程和 64 个协程各累计让出 1,048,576 次。单次让出时间包含分摊后的放行和收尾开销。
- **跨线程往返**　每轮 10,000 个任务，一次只有一个未完成任务，提交后立即 `get()`。用 [Linux getrusage](https://man7.org/linux/man-pages/man2/getrusage.2.html) 的 `RUSAGE_SELF.ru_nvcsw` 增量除以 10,000 统计整个进程的主动线程切换，不包括协程内部的切换。环境不允许读取 `perf` 硬件计数器。
- **吞吐**　每个生产者提交 32,768 个任务，每批 512 个，整批提交后按顺序取回。所有生产者同步开始，到最晚的生产者完成时结束。线程创建、绑核、缓冲区预留和销毁不计时。CSV 中 `_ops` 列单位为任务/秒。
- **波动**　Okonomiyaki 的 64 协程让出耗时四分位区间为 4.51–4.80 ns，concurrencpp 的跨线程 P99 四分位区间为 0.956–2.232 µs。纳秒级测量对编译产物和系统负载敏感。主项目的单库微基准使用不同的任务与批量设置，应在同一套基准内比较。

## 复现

从仓库根目录运行。需要 Linux、Python 3、Ninja、CMake 3.30+、支持 C++26 的编译器以及 Boost 头文件。建议使用上表版本和 8 个独立物理核。脚本优先挑选不同核，资源不足时会提示共享核心。

```sh
cmake -S benchmarks/compare -B build/compare -G Ninja \
  -DCMAKE_BUILD_TYPE=Release -DCMAKE_CXX_FLAGS=-g
cmake --build build/compare --parallel 8
python3 benchmarks/compare/run.py build/compare/compare_schedulers \
  --rounds 15 --output build/compare/results.csv
```

如果 Boost 未安装到系统搜索路径，在配置命令中追加 `-DBOOST_INCLUDE_DIR=/path/to/include`，该目录下应有 `boost/asio`。当前工作区使用 `-DBOOST_INCLUDE_DIR="$PWD/build/compare-deps/boost/usr/include"`。

此目录使用独立的 CMake 工程。首次配置会下载指定版本的 libcoro 和 concurrencpp 并核对 SHA-256。离线构建可以通过 `FETCHCONTENT_SOURCE_DIR_LIBCORO`、`FETCHCONTENT_SOURCE_DIR_CONCURRENCPP` 指定本地源码目录。主库及其原有预设无需下载这些依赖。
