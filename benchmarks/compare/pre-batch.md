# C++ 协程调度器性能对比（批处理改造前）

[分片间原始数据](results/i7-11700t-shards.csv) · [五库原始数据](results/i7-11700t-seastar.csv) · [运行时改造前后](runtime.md) · [复现方法](#复现)

**分片 0 向分片 1 逐次提交空任务时，Okonomiyaki 平均往返 524 ns，Seastar 为 1,026 ns。在测试的批量大小中，Seastar 从每批 4 个起领先，每批 64 个时吞吐达到 Okonomiyaki 的 7.41 倍。** 这是同一台 i7-11700T 上 36 轮测量的中位数。任务只返回编号，未测网络、磁盘、计时器或业务处理。

## 分片之间直接通信

两个库各启动两个分片，分别固定在 CPU 4 和 5。[同一段协程](harness.hpp)在分片 0 发出一批请求到分片 1，再按顺序 `co_await` 全部结果并逐个核对。Okonomiyaki 使用 [`scheduler::submit`](main.cpp) 和默认 SPSC 通道，Seastar 使用 [`smp::submit_to`](https://raw.githubusercontent.com/scylladb/seastar/seastar-25.05.0/include/seastar/core/smp.hh)。计时在分片 0 内完成，排除启动和外部线程等待。

每个批量大小都执行 32,768 个请求。表中耗时为每轮总耗时除以请求数，再取 36 轮中位数，括号是第 25 至 75 百分位。**只有每批 1 个时，该指标才表示逐次往返耗时。** 多个请求可以重叠执行，表中的摊销耗时越低，吞吐越高。吞吐比用 Okonomiyaki 耗时中位数除以 Seastar 耗时中位数，最后一列按同轮比较，O 代表 Okonomiyaki，S 代表 Seastar。

![不同批量大小下两库跨分片耗时的 36 轮中位数和四分位区间](results/i7-11700t-shards.svg)

| 每批请求数 | Okonomiyaki ns/请求 | Seastar ns/请求 | Seastar 吞吐 / Okonomiyaki 吞吐 | 领先轮次（O / S） |
| --- | ---: | ---: | ---: | ---: |
| 1 | **524.42** (499.99–548.73) | 1026.06 (1011.72–1057.35) | 0.51× | 36 / 0 |
| 2 | **409.99** (395.65–432.15) | 567.67 (556.29–589.57) | 0.72× | 36 / 0 |
| 4 | 417.58 (399.45–436.62) | **324.34** (316.05–347.89) | 1.29× | 5 / 31 |
| 8 | 445.75 (411.78–467.67) | **203.45** (195.67–212.46) | 2.19× | 0 / 36 |
| 16 | 447.42 (425.64–473.15) | **127.57** (124.28–138.51) | 3.51× | 0 / 36 |
| 32 | 537.29 (509.78–557.84) | **91.15** (89.84–102.80) | 5.89× | 0 / 36 |
| 64 | 542.36 (518.22–576.58) | **73.15** (72.24–78.61) | 7.41× | 0 / 36 |
| 128 | 548.35 (529.91–569.39) | **67.40** (64.77–72.98) | 8.14× | 0 / 36 |

在 1 和 2 两个测点，Okonomiyaki 均领先 36 轮。每批 4 个时 Seastar 领先 31 轮，每批 8 至 128 个的所有测点均领先 36 轮。未测每批 3 个或其他中间值，实际分界会随负载改变。

[Seastar 的消息队列](https://raw.githubusercontent.com/scylladb/seastar/seastar-25.05.0/src/core/reactor.cc)会批量发送请求和响应。[Okonomiyaki 的分片投递](../../src/scheduler.cpp)会在每次向远端通道入队时调用 `wake()`，涉及一次原子交换。后续可用对照实验分别测试合并通知和批量提交。当前测量包含协程、结果状态、队列与调度，无法单独确定各项成本。

## 本地让出与外部线程往返

Okonomiyaki 的本地让出时间和外部往返 P50、P99 中位数最低。外部线程通过 Seastar 的 [`alien::submit_to`](https://raw.githubusercontent.com/scylladb/seastar/seastar-25.05.0/include/seastar/core/alien.hh) 获取 `std::future`，通过 Okonomiyaki 的多生产者收件箱获取 `rt::future`。此处的往返包括创建任务、投递、执行、等待和取回结果。衡量分片间通信请看上表。

| 实现 | 单协程让出 ns | 64 个协程轮转 ns | 往返 P50 µs | 往返 P99 µs | 每次往返的主动线程切换 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Okonomiyaki | **4.81** | **4.32** | **0.489** | **1.603** | **0.0026** |
| Seastar | 24.29 | 24.08 | 2.392 | 5.774 | 1.0048 |
| Boost.Asio | 26.69 | 26.72 | 4.965 | 17.090 | 2.0000 |
| libcoro | 48.22 | 48.40 | 4.826 | 17.669 | 2.0000 |
| concurrencpp | 28.37 | 26.78 | 0.720 | 2.557 | 0.0128 |
| concurrencpp 对照组 | 26.05 | 24.11 | 2.561 | 7.242 | 0.8407 |

本地让出指同一工作线程上的重新排队和恢复。每次往返的主动线程切换按整个进程计算，不含协程切换。concurrencpp 对照组保留同一执行器和重新排队操作，将原生 `result<T>` 换成 `null_result`、显式 `std::promise<T>` 和 `std::future<T>`，因此返回类型、分配和等待方式都会变化。

本机的尾延迟波动较大。Okonomiyaki 有 7 轮的外部往返 P99 超过 100 µs，Seastar 有 5 轮。两者最慢一轮的 P99 分别为 1,430 µs 和 401 µs。表中各轮 P99 的中位数不能用作延迟上界。

## 外部线程批量投递

四种外部空任务投递场景均由 concurrencpp 领先。下表单位为百万任务/秒，越高越好。每个生产者批量投递 512 个空任务后按序取回。轮询时每个生产者向所有工作线程发任务，固定配对时每个生产者只投递给专属工作线程。

| 实现 | 1 发 1 收 | 1 发 4 收轮询 | 4 发 4 收轮询 | 4 发 4 收固定配对 |
| --- | ---: | ---: | ---: | ---: |
| Okonomiyaki | 1.872 | 1.253 | 4.462 | 5.996 |
| Seastar | 1.092 | 0.990 | 3.315 | 3.355 |
| Boost.Asio | 0.501 | 0.425 | 1.333 | 1.437 |
| libcoro | 0.841 | 0.687 | 2.376 | 2.627 |
| concurrencpp | **2.771** | **1.707** | **4.938** | **8.356** |
| concurrencpp 对照组 | 1.156 | 0.824 | 3.296 | 3.511 |

下表固定为一个生产者和一个工作线程，改变任务内部让出的次数。单位为百万任务/秒。生产和消费可以重叠，批次内排队和等待时间也会变化，因此吞吐不一定随让出次数单调下降。

| 每个任务的让出次数 | Okonomiyaki | Seastar | Boost.Asio | libcoro | concurrencpp | concurrencpp 对照组 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 1.872 | 1.092 | 0.501 | 0.841 | **2.771** | 1.156 |
| 1 | 1.895 | 1.577 | 0.494 | 0.871 | **4.519** | 1.236 |
| 4 | 1.787 | 1.525 | 0.517 | 0.849 | **4.902** | 1.246 |
| 16 | 1.702 | 1.128 | 0.473 | 0.570 | **1.972** | 0.891 |
| 32 | **1.610** | 0.772 | 0.402 | 0.399 | 1.061 | 0.677 |
| 64 | **1.322** | 0.483 | 0.291 | 0.251 | 0.571 | 0.449 |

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
- **采样**　每种实现每轮独立启动，轮换顺序。两组各 18 轮，合并后取 36 轮中位数，保留全部样本。CPU 频率由系统管理。外部测试期间存在 CPU 争用，例如第 4、5、21、24、27 轮多家库的尾延迟同时升高。P50、P99 分别先在每轮内计算，再对各轮取中位数。计时使用 `std::chrono::steady_clock`。
- **预热**　外部测试启用 4 个工作线程，固定到 CPU 4–7。生产者固定到 CPU 0–3。各工作线程预热 50,000 次让出，第一个工作线程再执行 1,000 次外部往返和至少 50 ms 连续让出。分片间测试以每批 64 个请求预热至少 50 ms。初测发现单协程短测试波动较大，因此增加了这段定时预热。此前 18 轮的[五库初测](results/i7-11700t-seastar-initial.csv)和[分片初测](results/i7-11700t-shards-initial.csv)单独保存。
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
  --seastar build/compare/compare_seastar --shards-only \
  --rounds 36 --output build/compare/shards.csv
python3 benchmarks/compare/run.py build/compare/compare_schedulers \
  --seastar build/compare/compare_seastar \
  --rounds 36 --output build/compare/results.csv
```

脚本优先选择不同的物理核。完整对比建议使用 8 个独立物理核，Seastar 的每个分片需要独立的逻辑 CPU。可用 `-DCMAKE_PREFIX_PATH=/path/to/prefix` 指定包含 Seastar CMake 配置的安装前缀，可用 `-DBOOST_INCLUDE_DIR=/path/to/include` 指定 Boost 头文件目录。

只跑原有四个库时，配置 `-DOKONOMIYAKI_COMPARE_SEASTAR=OFF`（默认值），运行第二条 Python 命令并去掉 `--seastar` 及其路径。独立的对比工程首次配置会下载指定版本的 libcoro 和 concurrencpp 并核对 SHA-256。离线构建可通过 `FETCHCONTENT_SOURCE_DIR_LIBCORO` 和 `FETCHCONTENT_SOURCE_DIR_CONCURRENCPP` 指定本地源码。主库及其预设无需下载上述依赖。

历史结果可查看[上一次四库数据](results/i7-11700t-optimized.csv)和[改造前的跨库报告](baseline.md)。预热、执行顺序和系统负载可能有差异，跨库排名采用同一轮组内的数据。
