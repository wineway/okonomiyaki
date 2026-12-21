# 调度链表预取实测

**预取对大规模乱序轮转和多分片批量通信有帮助，小队列上可能增加开销。**
`OKONOMIYAKI_ENABLE_SCHEDULER_PREFETCH` 默认关闭。建议用实际的队列宽度、帧分布和发送批量复测后再开启。

[调度器](../../src/scheduler.cpp) 在执行当前节点前，用 `__builtin_prefetch` 提示读入同一队列的下一节点。
本地 FIFO 只在非尾节点上复用已经取出的 `next`，队尾的链接可以未初始化。跨分片请求和回包在出队后
预取非空的新队首。普通循环和 Poller 循环均适用，不改变排队顺序、每轮配额或单协程直接恢复路径。

## 耗时对比

Intel Core i7-11700T，16 MiB L3，Linux，GCC 15.2 和 Clang 21.1.8，Release 加 `-g`。
每轮启动新进程，交替先测关闭版和开启版。表中为中位数，单位 ns，负值表示耗时下降。
[汇总 CSV](results/prefetch.csv) 包含四分位数、同轮胜出次数及其他窗口和批量，变化率由未舍入的中位数计算。

| 负载 | GCC 关 → 开 | 变化 | Clang 关 → 开 | 变化 |
|---|---:|---:|---:|---:|
| local，64 协程让出 | 1.945 → 2.083 | +7.1% | 2.503 → 2.507 | +0.2% |
| ready，顺序 4,096 | 3.289 → 3.333 | +1.3% | 3.488 → 3.611 | +3.5% |
| ready，乱序 512 | 3.977 → 3.321 | −16.5% | 4.219 → 3.769 | −10.7% |
| ready，乱序 32,768 | 11.638 → 11.168 | −4.0% | 11.158 → 11.226 | +0.6% |
| ready，顺序 131,072 | 6.681 → 6.642 | −0.6% | 7.087 → 6.758 | −4.6% |
| ready，乱序 131,072 | 27.071 → 19.987 | −26.2% | 27.047 → 19.276 | −28.7% |
| fanout，4 分片，每批 8 项 | 23.717 → 22.661 | −4.5% | 27.222 → 26.279 | −3.5% |
| fanout，4 分片，每批 1 项 | 51.140 → 51.136 | −0.01% | 56.024 → 56.800 | +1.4% |

- [ready](../ready.cpp)、[local](../local.cpp) 和 [calls](../calls.cpp) 绑 CPU 5，测 32 轮。
  ready 每项使用新的 64 MiB 分片，按分配顺序或以种子 489 打乱预建任务再入队。队列宽度包含驱动协程。
  当时逐个提交预建任务，当前基准用 `when_all` 将驱动协程和其他任务一起入队。
  预热 4 圈后计时 2,097,152 次让出，每圈驱动让出一次，其他协程各让出一次。计时排除创建、打乱、提交和回收。
  乱序 131,072 在 GCC 和 Clang 下分别有 31 和 32 轮更快，同宽度顺序入队仅有 14 和 19 轮更快。
- [fanout](../fanout.cpp) 绑 CPU 4–7，两分片用 4、5，测 24 轮。表中为总耗时除以总任务数。
  4 分片每批 8 项在两种编译器下各有 24 轮更快。CSV 的 `window_p50`、`window_p99` 是另一次计时中
  每窗 64 项的整窗延迟。两分片每批 8 项的摊销耗时变化为 GCC −2.5%、Clang +1.0%。

## 单独移除消息预取

固定开启本地就绪队列预取，仅改变 `process_message`。GCC 和 Clang 都把出队时读到的
`item->next` 留在寄存器里，`if (messages.head)` 和预取复用这个值。回调后下一轮才重新读取队首，
删除预取代码仍需这次读取。纯本地轮转不执行消息处理。

独立运行 fanout，按上面的绑核方式轮换各版本 24 轮。下表为相对保留原实现的每任务耗时变化。

| 分片数 / 每批项数 | GCC 删整段 | Clang 删整段 | GCC 只删判空 | Clang 只删判空 |
|---|---:|---:|---:|---:|
| 2 / 8 | +0.8% | −2.1% | +1.4% | −2.5% |
| 4 / 1 | −0.2% | +0.3% | +1.1% | −1.1% |
| 4 / 8 | +4.3% | +3.3% | −0.9% | +0.1% |
| 4 / 64 | +5.3% | +1.9% | −1.1% | +1.0% |

4 分片每批 8 项时，删除整段在两种编译器下都只有 2 轮更快。另做 24 轮等长 NOP 对照，
仅替换消息预取指令后，GCC 和 Clang 的耗时分别上升 4.4% 和 3.9%，全部轮次都变慢。
仅替换非尾节点上的额外判空时，耗时分别变化 −0.2% 和 +0.6%，各有 12 轮更快，未见稳定收益。
同一负载另用 `perf stat` 测 12 轮，统计整个进程的用户态事件。只把消息预取换成 NOP 后，
`mem_load_retired.l1_miss` 中位数由 GCC 的 260 万增至 499 万，Clang 的 245 万增至 493 万。
该计数包括预热、吞吐和延迟测试，不能直接换算成访存等待时间。

## 预取指令与频率

反汇编确认开启版的两个调度循环各有三处 `prefetcht0`。为控制代码布局，另将开启版副本的六处指令
换成等长 NOP，交替测 16 轮。相对该对照，乱序 131,072 的耗时在 GCC 和 Clang 下分别下降 28.8% 和 28.2%，
4 分片每批 8 项下降 5.7% 和 3.6%，local 的 64 协程让出则上升 6.1% 和 13.3%。
单协程直接恢复不经过预取点，CSV 中该项的变化不能归因于预取命中。

另用 GCC 在 ready 的计时区间内用 `perf_event_open` 采集工作线程用户态事件，每版 16 轮。
乱序 131,072 时，每次让出的指令数从 39.58 增至 40.58，周期数从 89.23 降至 84.83，
`mem_load_retired.l1_miss` 从 1.956 降至 0.007。独立复测的 `mem_load_retired.fb_hit` 从 2.05 增至 3.12，
说明部分加载遇到已经在途的缓存行，仍可能等待数据。机器使用动态调频，按每轮周期数和耗时估算的中位频率
从 3.27 GHz 变为 4.40 GHz。**这一负载的周期数仅下降约 4.9%，不能把全部耗时降幅外推到固定频率的机器。**

## 复现

以下命令在同一份源码上切换开关，按机器调整 CPU 编号。换编译器时使用新的构建目录。

```sh
for mode in OFF ON
do
    cmake --preset release -B "build/prefetch-$mode" -DCMAKE_CXX_FLAGS=-g \
        -DOKONOMIYAKI_ENABLE_SCHEDULER_PREFETCH="$mode"
    cmake --build "build/prefetch-$mode" --target okonomiyaki_ready okonomiyaki_local \
        okonomiyaki_calls okonomiyaki_fanout
done
for bench in ready local calls
do
    python3 benchmarks/compare/local.py "build/prefetch-ON/okonomiyaki_$bench" \
        --baseline "build/prefetch-OFF/okonomiyaki_$bench" --cpu 5 --rounds 32 \
        --output "build/prefetch-$bench.csv"
done
for pair in $(seq 1 12)
do
    for mode in OFF ON ON OFF
    do
        echo "$mode"
        "build/prefetch-$mode/okonomiyaki_fanout" 8 4 5 6 7
    done
done
```
