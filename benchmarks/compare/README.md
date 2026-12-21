# C++ 协程调度器与跨分片批处理

本页记录跨分片批处理阶段的数据。后续测试见[按调用链分配协程帧](frame_stack.md)、
[协程与普通函数交替调用的栈采样及开销](coroutine_stack.md)、
[批量等待 when_all](when_all.md)、
[跨分片回包、轮询间隔与稀疏通信](transport.md)和[调度与分配实测](runtime-hot.md)。
早期记录包括[分片内调度三阶段实测](local.md)、[普通函数调用基准](calls.md)和[分片预分配内存](memory.md)。

历史报告中的 `prebuilt` 指直接提交已创建的任务。当前 [`submit` 接口](../../README.md#提交协程)只接受工厂，
调用基准和分片内基准已移除这些测点。原始数据保留当时的接口和测量结果。

[跨分片数据](results/batched.csv) · [分配与通知计数](results/batched-counts.csv) · [外部投递对照](results/batched-external.csv) · [五库数据](results/batch-schedulers.csv) · [复现方法](#复现)

**每批 64 个请求时，跨分片吞吐从每秒 167 万个提高到 1,470 万个，为旧版的 8.83 倍，同组 Seastar 的 1.21 倍。** 逐次跨分片往返耗时从 565 ns 降到 448 ns，下降 20.6%。外部生产线程的逐次往返 P50 则从 499 ns 升到 519 ns，增加 4.0%。

## 跨分片往返和吞吐

在 i7-11700T 上使用两个分片，固定到 CPU 4、5。[同一段协程](harness.hpp)在分片 0 发出一批请求到分片 1，按顺序 `co_await` 全部结果并核对编号，再发下一批。Okonomiyaki 使用 [`scheduler::submit`](main.cpp)，Seastar 使用 [`smp::submit_to`](https://raw.githubusercontent.com/scylladb/seastar/seastar-25.05.0/include/seastar/core/smp.hh)。计时从分片 0 内部开始，不包含启动和外部线程等待。

每个测点均完成 32,768 个请求。每轮总耗时除以请求数后取 36 轮中位数，单位为纳秒。**每批 1 个时表示逐次往返耗时，其余各行是每个请求的摊销耗时。** 吞吐比用两列耗时中位数相除。旧版为本次批处理改造之前、已经启用单条 SPSC 的版本。任务只返回编号，未测网络、磁盘、计时器或业务处理。

| 每批请求数 | 旧版 ns | 新版 ns | Seastar ns | 新版吞吐 / 旧版 | 新版吞吐 / Seastar |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 564.57 | **448.01** | 1107.98 | 1.26× | 2.47× |
| 2 | 450.44 | **283.99** | 611.48 | 1.59× | 2.15× |
| 4 | 482.08 | **200.97** | 351.60 | 2.40× | 1.75× |
| 8 | 492.88 | **146.28** | 219.11 | 3.37× | 1.50× |
| 16 | 499.07 | **98.45** | 141.89 | 5.07× | 1.44× |
| 32 | 574.39 | **75.86** | 101.96 | 7.57× | 1.34× |
| 64 | 600.48 | **68.01** | 82.32 | 8.83× | 1.21× |
| 128 | 598.70 | **61.15** | 73.13 | 9.79× | 1.20× |

![三种配置的每秒百万请求数及第 25 至 75 百分位](results/batch-throughput.svg)

图中蓝线为新版，灰色虚线为旧版，橙线为 Seastar，阴影表示第 25 至 75 百分位。以每批 64 个请求为例，新版耗时的四分位区间为 67.30–72.03 ns，旧版为 581.59–621.29 ns，Seastar 为 79.59–85.47 ns。新版在这个测点的 36 轮中有 35 轮快于 Seastar。

## 逐项关闭功能

同一组 36 轮内还测试了三个配置，每次只改变一项。逐条发布把 `batch_size` 从 8 调为 1，仍保留独立的请求和响应通道。另两列分别关闭 `pool_future_states` 或 `pool_remote_tasks`，让相关分配直接走堆。单位为纳秒/请求。

| 每批请求数 | 新版默认 ns | 逐条发布 ns | 关闭 Future 池 ns | 关闭任务池 ns |
| --- | ---: | ---: | ---: | ---: |
| 1 | 448.01 | 424.42 | 421.50 | 439.29 |
| 2 | 283.99 | 292.32 | 269.28 | 286.19 |
| 4 | 200.97 | 212.48 | 188.82 | 198.75 |
| 8 | 146.28 | 159.42 | 142.65 | 153.34 |
| 16 | 98.45 | 131.05 | 96.56 | 102.64 |
| 32 | 75.86 | 117.06 | 86.70 | 98.87 |
| 64 | 68.01 | 106.24 | 89.16 | 104.64 |
| 128 | 61.15 | 94.63 | 85.85 | 103.99 |

每批 64 个请求时，关闭批处理、Future 池、任务池分别让摊销耗时增至 106.24、89.16、104.64 ns。这些收益存在相互影响，不能相加。每批只有 1 个请求时逐条发布和关闭 Future 池都略快，可按实际并发量调整。旧版与新版的差异还包含在目标分片创建执行帧、将结果随响应送回等改动。

## 消息和分配次数

[计数程序](../paths.cpp)从空池开始，以每批 64 个请求执行 32,768 次往返。表中的每批请求数是应用的并发窗口。调度器内部的 `batch_size` 是每个目标的发布阈值，同一批 64 个请求在默认配置下分 8 次发布。

| 配置 | 请求批数 | 响应批数 | 唤醒状态更新 | 通知休眠线程 | 任务记录上游分配 | Future 池上游分配 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 新版默认 | 4096 | 4096 | 8192 | 2 | 1 | 1 |
| 逐条发布 | 32768 | 32768 | 65536 | 1 | 1 | 1 |
| 关闭 Future 池 | 4096 | 4096 | 8192 | 3 | 1 | 关闭 |
| 关闭任务池 | 4096 | 4096 | 8192 | 2 | 32768 | 1 |

- [SPSC 环](../../src/queues.hpp)的每个槽位持有一批消息的首尾指针，一次发布整批，接收端一次回收当前可见的槽位。满环后按原顺序进入溢出队列。
- [调度循环](../../src/scheduler.cpp)为请求和响应各用一条环。同一目标的两类消息可共用一次唤醒状态更新。本次共更新 8,192 次，较逐条发布的 65,536 次减少 87.5%。只有目标线程已休眠才调用 `notify_one()`，实际通知次数受系统调度影响。
- [任务记录](../../include/okonomiyaki/runtime/scheduler.hpp)在发起分片分配，复用工厂存储空间携带值或异常，回到原分片后兑现 Promise 并回收。任务记录和 [Future 的共享状态](../../include/okonomiyaki/runtime/detail/shard_storage.hpp)在本次测试版本中分别从独立的 16 KiB 存储区分配。两池各申请一次上游内存。计数不包含协程帧、用户对象或标准库桥接状态。超过 1,024 字节或对齐要求超过 `max_align_t` 的块直接使用上游资源。当前版本见[分片内存区](../../README.md#使用本地内存池)。

## 外部线程投递对照

外部生产者向多生产者收件箱提交，主路径不使用分片间的两个环。新旧程序交替运行 18 轮，表格单列这组实验，M/s 表示百万任务/秒。

| 指标 | 旧版 | 新版 | 变化 |
| --- | ---: | ---: | ---: |
| 单协程让出 ns | 4.940 | 4.435 | -10.2% |
| 64 协程轮转 ns | 4.453 | 4.179 | -6.2% |
| 外部往返 P50 ns | 498.500 | 518.500 | +4.0% |
| 外部往返 P99 ns | 1596.500 | 1581.000 | -1.0% |
| 1 发 1 收 M/s | 1.865 | 1.805 | -3.2% |
| 1 发 4 收轮询 M/s | 1.275 | 1.287 | +1.0% |
| 4 发 4 收轮询 M/s | 4.508 | 4.460 | -1.1% |
| 4 发 4 收固定配对 M/s | 6.225 | 6.136 | -1.4% |

外部投递 P50 上升了 20 ns，P99 下降 15.5 ns，批量吞吐变化在 −3.2% 至 +1.0% 之间。该路径和分片间的消息传输分开计时，外部线程的提交延迟不能直接推算跨分片耗时。

## 五库横向对比

以下三张表来自独立的 18 轮对比，全部执行结果均经核对。Seastar 的外部线程通过 [`alien::submit_to`](https://raw.githubusercontent.com/scylladb/seastar/seastar-25.05.0/include/seastar/core/alien.hh) 获取 `std::future`。本地让出时间包含重新排队和恢复，外部往返时间包含创建、投递、执行、等待和取回结果。

| 实现 | 单协程让出 ns | 64 协程轮转 ns | 往返 P50 µs | 往返 P99 µs | 主动线程切换/次 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Okonomiyaki | **4.39** | **4.26** | **0.526** | 1.619 | **0.0019** |
| Seastar | 24.09 | 24.80 | 2.350 | 5.826 | 1.0042 |
| Boost.Asio | 27.50 | 27.42 | 4.983 | 12.043 | 2.0000 |
| libcoro | 52.86 | 49.41 | 4.806 | 11.541 | 2.0000 |
| concurrencpp | 28.67 | 27.04 | 0.698 | **1.071** | 0.0066 |
| concurrencpp 对照组 | 26.95 | 24.50 | 2.555 | 6.540 | 0.8226 |

concurrencpp 对照组保留同一执行器和重新排队操作，将原生 `result<T>` 换成 `null_result` 加显式 `std::promise<T>` 与 `std::future<T>`，同时改变返回类型、分配和等待方式。

空任务吞吐的单位为百万任务/秒，越高越好。轮询时每个生产者向所有工作线程发任务，固定配对时每个生产者只投递给专属工作线程。

| 实现 | 1 发 1 收 | 1 发 4 收轮询 | 4 发 4 收轮询 | 4 发 4 收固定配对 |
| --- | ---: | ---: | ---: | ---: |
| Okonomiyaki | 1.799 | 1.278 | 4.417 | 6.012 |
| Seastar | 1.089 | 1.000 | 3.369 | 3.331 |
| Boost.Asio | 0.505 | 0.425 | 1.319 | 1.413 |
| libcoro | 0.836 | 0.696 | 2.364 | 2.583 |
| concurrencpp | **2.712** | **1.752** | **4.909** | **8.314** |
| concurrencpp 对照组 | 1.181 | 0.825 | 3.348 | 3.481 |

固定一个生产者和一个工作线程，改变任务内部的强制让出次数。单位为百万任务/秒。批次内排队和等待时间也会变化，吞吐不一定随让出次数单调下降。

| 任务内让出次数 | Okonomiyaki | Seastar | Boost.Asio | libcoro | concurrencpp | concurrencpp 对照组 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 1.799 | 1.089 | 0.505 | 0.836 | **2.712** | 1.181 |
| 1 | 1.898 | 1.590 | 0.489 | 0.872 | **4.117** | 1.237 |
| 4 | 1.809 | 1.568 | 0.520 | 0.862 | **4.861** | 1.222 |
| 16 | 1.729 | 1.128 | 0.475 | 0.571 | **2.007** | 0.922 |
| 32 | **1.679** | 0.776 | 0.405 | 0.405 | 1.085 | 0.686 |
| 64 | **1.321** | 0.496 | 0.293 | 0.251 | 0.588 | 0.453 |

## 测量条件

| 实现 | 外部线程提交到指定工作线程 | 强制让出 | 结果 |
| --- | --- | --- | --- |
| [Okonomiyaki 0.1.0](../../include/okonomiyaki/runtime/scheduler.hpp) | `scheduler::submit` | `this_shard::yield()` | `rt::future` |
| [Seastar 25.05.0](seastar.cpp) | `alien::submit_to` | [`seastar::yield()`](https://raw.githubusercontent.com/scylladb/seastar/seastar-25.05.0/include/seastar/util/later.hh) | `std::future` |
| [Boost.Asio 1.38.0](https://www.boost.org/latest/doc/html/boost_asio/overview/composition/cpp20_coroutines.html)，Boost 1.90.0 | `io_context{1}` 和 `co_spawn` | [`post(deferred)`](https://www.boost.org/doc/libs/latest/doc/html/boost_asio/reference/post.html) | `use_future` |
| [libcoro v0.17.0](https://github.com/jbaldwin/libcoro/blob/v0.17.0/include/coro/thread_pool.hpp) | 单线程 `thread_pool` 和 `spawn_detached` | `pool.yield()` | 显式 `std::promise` 返回 future |
| [concurrencpp v.0.1.7](https://github.com/David-Haim/concurrencpp/tree/v.0.1.7) | `worker_thread_executor` 和 `executor_tag` | [`resume_on`](https://github.com/David-Haim/concurrencpp#resume_on-function) | 原生 `result` 或对照组 future |

- **构建环境**　Intel Core i7-11700T，8 个物理核，Ubuntu 26.04，GCC 15.2，CMake 4.2.3。两个基准程序均使用 `-O3 -DNDEBUG -g`。Okonomiyaki 与原有适配器为 C++26。独立的 Seastar 适配器使用 C++23，匹配 Ubuntu 的预编译静态库 `seastar-dev 25.05.0-1`。库本身的编译选项由发行版决定。
- **Seastar 配置**　独立进程运行 `app_template`，指定 `--memory 1G --reactor-backend epoll`，使用默认空闲轮询策略。基准机无法打开 `perf_event`，Seastar 的停顿检测回退到 POSIX 定时器，定时器线程也无法启用 `SCHED_FIFO`。这些环境限制可能影响尾延迟。
- **采样**　每种实现每轮独立启动，轮换顺序。跨分片六组配置各 36 轮，外部投递新旧对照和五库对照各 18 轮。保留全部样本。P50、P99 分别先在每轮内计算，再对各轮取中位数。CPU 频率由系统管理。计时使用 `std::chrono::steady_clock`，主机上还有其他进程。
- **预热**　外部测试启用 4 个工作线程，固定到 CPU 4–7。生产者固定到 CPU 0–3。各工作线程预热 50,000 次让出，第一个工作线程再执行 1,000 次外部往返和至少 50 ms 连续让出。分片间测试以每批 64 个请求预热至少 50 ms。
- **本地让出**　先阻塞目标工作线程并排入全部任务，从放行到收齐结果计时。单协程和 64 个协程各累计让出 1,048,576 次，单次耗时包含分摊的放行与收尾开销。Seastar 使用每次都调度的 `yield()`，未用按需让出的 `maybe_yield()`。
- **外部往返**　每轮 10,000 次，提交后立即 `get()`。用 [Linux getrusage](https://man7.org/linux/man-pages/man2/getrusage.2.html) 的 `RUSAGE_SELF.ru_nvcsw` 增量除以样本数计算主动线程切换。
- **外部吞吐**　每个生产者提交 32,768 个任务。计时从所有生产者同步开始到最后一个收齐结果，排除线程创建、绑核、缓冲区预留和销毁。所有任务的返回编号均经过核对。CSV 中 `_ops` 为任务/秒，`_ns` 为纳秒。

## 复现

从仓库根目录运行。需要 Linux、Python 3、Ninja、CMake 3.30+、支持 C++26 的编译器、Boost 头文件，以及开启 Seastar 时所需的开发包。Ubuntu 26.04 对应的依赖如下。

```sh
sudo apt-get install seastar-dev pkg-config libboost-filesystem-dev \
  libboost-program-options-dev libboost-test-dev libboost-thread-dev \
  libc-ares-dev libfmt-dev liblz4-dev libgnutls28-dev libhwloc-dev \
  libsctp-dev libyaml-cpp-dev libprotobuf-dev systemtap-sdt-dev

cmake -S benchmarks/compare -B build/compare -G Ninja \
  -DCMAKE_BUILD_TYPE=Release -DCMAKE_CXX_FLAGS=-g \
  -DOKONOMIYAKI_COMPARE_SEASTAR=ON
cmake --build build/compare --parallel 8

python3 benchmarks/compare/run.py build/compare/compare_schedulers \
  --seastar build/compare/compare_seastar --shards-only --profiles \
  --rounds 36 --output build/compare/shards.csv
python3 benchmarks/compare/run.py build/compare/compare_schedulers \
  --seastar build/compare/compare_seastar \
  --rounds 18 --output build/compare/results.csv

cmake --preset release
cmake --build --preset release --parallel 8
./build/release/okonomiyaki_paths --transport 4 5
```

上面第一条 Python 命令测量当前版本、Seastar 和三组关闭功能的配置。要加入旧版，用相同编译选项构建[批处理改造前](pre-batch.md)的基准程序并保留在独立路径。本次工作区已保留 `build/pre-batch/compare_schedulers`。两组新旧对照使用以下命令。

```sh
python3 benchmarks/compare/run.py build/compare/compare_schedulers \
  --shards-only --profiles --baseline build/pre-batch/compare_schedulers \
  --seastar build/compare/compare_seastar --rounds 36 \
  --output build/compare/batched.csv
python3 benchmarks/compare/run.py build/compare/compare_schedulers \
  --baseline build/pre-batch/compare_schedulers --rounds 18 \
  --output build/compare/batched-external.csv
```

脚本优先选择独立物理核。完整对比建议使用 8 个物理核，Seastar 的每个分片需要独立的逻辑 CPU。单独运行计数程序时请按允许的 CPU 集合替换 4 和 5，或省略两者。可用 `-DCMAKE_PREFIX_PATH=/path/to/prefix` 指定 Seastar 安装前缀，使用 `-DBOOST_INCLUDE_DIR=/path/to/include` 指定 Boost 头文件路径。

不使用 Seastar 时，配置 `-DOKONOMIYAKI_COMPARE_SEASTAR=OFF`（默认值），运行时去掉 `--seastar` 及其路径。`--shards-only --profiles` 可以单独运行。首次配置对比工程会下载指定版本的 libcoro 和 concurrencpp 并核对 SHA-256。离线构建可设置 `FETCHCONTENT_SOURCE_DIR_LIBCORO` 和 `FETCHCONTENT_SOURCE_DIR_CONCURRENCPP`。主库及其预设不依赖这些包。

历史结果可查看[上次五库对比](pre-batch.md)、[首轮运行时改造](runtime.md)和[初版报告](baseline.md)。各组测试的顺序和主机负载不同，性能变化请按组内数据计算。
