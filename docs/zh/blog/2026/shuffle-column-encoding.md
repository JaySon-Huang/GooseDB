---
title: "Shuffle 压缩的下一笔账：列级别做类型感知编码"
date: 2026-12-15
order: 11
author: [goosedb-team]
hideAuthor: true
editorial: true
readingTime: "15 分钟阅读"
tags: [distributed, performance, benchmarks, engineering]
summary: "上一篇算出 LZ4 的盈亏线在约 279 MB/s/核；这一篇沿着同一个思路再往前一步：GooseDB 的 shuffle 本身是列式 GooseFrame，整数列改用 ForBitPack / DeltaBitPack / PforFastLanes1024，字符串列使用列级 LZ4，并在所有实质列都被列编码覆盖时跳过整块 LZ4。两机 + rustfs 的 TPC-H SF100 实测中，列编码在 LZ4 基础上把远端 wire bytes 再降 35%–49%，同时把整块压缩 CPU 降到毫秒级（列编解码 CPU 上升，二者大致相抵），但也暴露出 Auto 选码的 CPU 开销、高速链路 wall time 收益有限等新问题。"
outline: [2, 3]
aside: true
sidebar: false
prev:
  text: "零改 C++：我们在 duckdb-scales-zero 上用纯 SQL 搓出了一套三层跨 Stage Runtime Filter"
  link: /zh/blog/2026/pure-sql-runtime-filter
---

上一篇 [Shuffle 压缩这笔账](/zh/blog/2026/shuffle-compression) 得出过一个有点反直觉的结论：在高速网络上，始终开启 LZ4 压缩 shuffle 反而会让查询变慢。

例如在 `4 × i8g.xlarge`、9.93 Gbps 的同 AZ 集群上，常开压缩比关闭慢 6.4%；在 `2 × c7gn.2xlarge`、37.70 Gbps 的集群上，8 道重查询整体慢了 21.4%。问题不在于 LZ4 本身慢——它已经是通用压缩里最快的一档——而在于压缩始终存在一个竞争关系：

```text
压缩是否划算 ⇔ 每核可分摊的网络带宽 B/c < 编解码等效吞吐 R_codec × (1 − 1/r)
```

在那组 SF100 测试中，LZ4 平均压缩比约 `2.42×`，单核压缩 636 MB/s、边际解压约 1,880 MB/s，综合等效吞吐约 `475 MB/s/核`。换算成临界点，大约在 **279 MB/s/核（约 2.23 Gbps/核）**：每核带宽低于这条线，压缩通常划算；高于这条线，压缩消耗的 CPU 时间就可能超过省下的网络时间。

那么问题来了：**既然 GooseDB 的 shuffle 数据本身是列式格式，能不能不只依赖通用 LZ4，而是利用列类型和值域结构，用更适合列数据的编码来扩大压缩收益区间？**

这篇是我们对列编码的第一次系统性尝试：先从整数列开始，随后补上字符串列 LZ4 和 chunk 级压缩跳过。

## 为什么列式 Shuffle 值得“按类型压缩”

GooseDB 的 exchange 使用列式的 `GooseFrame` 格式传输数据。与把一行行数据拼成字节流再交给 LZ4 不同，列式格式天然知道每个值的物理类型：

- 这一列是 `Int64`、`Int32` 还是 `UInt64`；
- 值是连续递增的 `orderkey`，还是只在很小范围内波动的 `quantity`；
- 列里是否存在大量重复值、长游程或 NULL。

通用压缩算法看不到这些信息，它只能看到一段字节；列类型编码则可以直接利用这些结构：

- **ForBitPack**：以最小值为基准，按本页取值跨度所需的位宽把所有值逐个 bit-pack，同时存最小值与位宽；
- **DeltaBitPack**：先存首值与相邻差值，再对差值做 zigzag + bitpack；
- **PforFastLanes1024**：允许少量离群值用 patch 表示，主数据流按 1024 个值一块做 FastLanes 转置位打包，兼顾压缩率和并行解码；
- **RLE**：适合长游程或低基数列。

这些编码不是新东西，GooseDB 在存储格式里已经实现并使用了多种类型感知编码。但在这次修改之前，exchange 里的列编码只有 `NULL / FLAT / CONSTANT / DICTIONARY`，还没有把整数类型编码带进 shuffle 的 `GooseFrame`。这次实际接入 exchange 的整数编码是 ForBitPack / DeltaBitPack / PforFastLanes1024 三种；RLE 只参与了下面的微基准与盈亏线对照，尚未作为 exchange 列编码实现。

## 先看微基准：比 LZ4 能多拿多少

在动手改 exchange 前，我们先对 TPC-H 的整数列测了一组单核微基准，比较压缩率以及等效编解码吞吐（`raw_bytes / (encode_time + decode_time)`，与上一篇的 `R_codec` 口径一致）：

| 编码 | 压缩率（原始/编码后） | 单核等效编解码吞吐 |
| --- | ---: | ---: |
| LZ4 | 2.04× | 0.32 GB/s |
| ForBitPack | 5.32× | 1.79 GB/s |
| DeltaBitPack | 10.63× | 1.30 GB/s |
| PforFastLanes1024 | 5.32× | 1.94 GB/s |
| RLE | 3.19× | 0.66 GB/s |

这组数据全部来自同一台测试机、同一批 TPC-H 整数列的测试，编码和解码吞吐口径一致，因此可以直接横向对比。LZ4 作为通用字节压缩的参照也在同一张表里：它的压缩率约为 2.04×，等效编解码吞吐约 0.32 GB/s，均明显低于 ForBitPack / DeltaBitPack / PforFastLanes1024 三种编码。结论很清楚：

- 类型感知编码的压缩率可以明显高于通用 LZ4；
- 编解码吞吐可以达到 LZ4 的 4–6 倍（RLE 约 2 倍）；
- 更重要的是，在相同压缩率下它们的 CPU 成本更低，因此盈亏线的每核带宽阈值会被推得更高。

当然，这些编码都高度依赖数据形态：值域越小、相邻差值越集中、离群值越少，FOR/Delta/PFOR 的效果越好；对高熵、值域跨度接近打满 64 bit 的数据，它们可能完全没有收益。所以实现里不能无条件套编码，必须做候选选择和失败回退。

### 字符串列：DictBitPack 与 FSST 的预研

整数编码之后，TPC-H 里剩下的主要可压缩数据是字符串。为了判断这类编码是否值得带入 exchange，我们先用同一套单核方法测了存储里已有的 `DictBitPack` 和 `FSST`（它们还没有接入 exchange，这里测的是现有存储实现本身）。简单说，`DictBitPack` 为字符串建字典并用 bit-pack 存下标，`FSST` 则按训练出的 symbol table 把常见子串替换成短码。

数据取 TPC-H SF100 每张大表前 100 万行，共 25 个字符串列，plain body 合计约 607 MB；按 32,768 行 chunk 编码，在本地单机上以 release 构建、单线程运行，3 次取最快。raw 是 plain UTF8 列的完整序列化 body（长度 bitpack + payload），压缩率包含字典 sidecar / FSST symbol table；等效吞吐口径同前（`raw_bytes / (encode + decode)`）。其中 `DictBitPack` 只在满足存储字典条件（字典项 ≤ 65,536 且不超过行数一半）的列上测试，计入建字典、sidecar 和 codes 编解码；`FSST` 计入每 chunk 采样训练 symbol table 以及表序列化/反序列化。

| 范围 | 编码 | 压缩率 | 单核等效吞吐 |
| --- | --- | ---: | ---: |
| 全部 25 个字符串列 | LZ4 | 2.24× | 0.37 GB/s |
| 全部 25 个字符串列 | FSST（含训练/表） | 2.89× | 0.10 GB/s |
| 全部 25 个字符串列 | FSST（仅 body） | 2.90× | 0.12 GB/s |
| 11 个可建字典列 | LZ4 | 3.18× | 0.47 GB/s |
| 11 个可建字典列 | FSST（含训练/表） | 5.20× | 0.12 GB/s |
| 11 个可建字典列 | **DictBitPack** | **18.23×** | **0.25 GB/s** |

几个代表列的结果（压缩率 / 单核等效吞吐，吞吐单位 GB/s；FSST 为含训练/表的完整口径）：

| 列 | 数据形态 | LZ4 | FSST | DictBitPack |
| --- | --- | ---: | ---: | ---: |
| `lineitem.l_shipinstruct` | 4 种长字符串 | 4.79× / 0.59 | 5.55× / 0.19 | **49.55× / 0.35** |
| `part.p_type` | 150 种 | 2.83× / 0.43 | 6.45× / 0.20 | **18.93× / 0.56** |
| `part.p_mfgr` | 5 种 | 5.47× / 0.67 | 6.99× / 0.19 | **37.04× / 0.43** |
| `orders.o_orderpriority` | 5 种 | 2.99× / 0.43 | 6.71× / 0.18 | **23.61× / 0.25** |
| `lineitem.l_linestatus` | 2 种、1 字节 | 2.46× / 0.26 | 1.00× / 0.02 | **7.97× / 0.04** |
| `customer.c_comment` | 高基数文本 | 2.63× / 0.34 | **3.42× / 0.13** | — |
| `orders.o_comment` | 高基数文本 | 2.52× / 0.32 | **3.26× / 0.12** | — |
| `part.p_name` | 高基数文本 | 2.17× / 0.32 | **3.34× / 0.13** | — |
| `customer.c_name` | 连续编号名字 | **4.30× / 0.53** | 3.82× / 0.03 | — |
| `customer.c_address` | 近随机字母数字 | 1.00× / 4.66 | 1.04× / 0.08 | — |

三个结论很明确：

- **低基数字符串应该优先用 `DictBitPack`**。典型压缩率达到 10–50×，明显超过 LZ4 和 FSST；但对 `lineitem.l_linestatus` 这种 1 字节枚举，建字典的固定开销使等效吞吐只有约 0.04 GB/s（FSST 在这类单字符枚举上也完全无收益，压缩率 1.00×）。这说明字符串编码必须按列形态选择，不能一刀切套用任何单一字符串编码。
- **FSST 在高基数文本上能比 LZ4 多省约 20%–35% 字节**，如 `customer.c_comment` 3.42× vs 2.63×、`orders.o_comment` 3.26× vs 2.52×；但在连续编号的 `customer.c_name` / `supplier.s_name` 上反而低于 LZ4（3.82× vs 4.30×），随机地址 `customer.c_address` 两者都几乎压不动（LZ4 的 4.66 GB/s 来自不可压缩数据的 literal fast path，不能视为有效压缩吞吐）。
- **当前字符串编码的 CPU 成本明显高于 LZ4，压缩率优势并不能直接换算成等效吞吐优势**。FSST 总体只有 0.10–0.12 GB/s，约为 LZ4 的 0.37 GB/s 的 27%–32%（慢 3–3.7 倍）；主要慢在 encode（例如 `customer.c_name` 100 万行 encode 约 566 ms，decode 仅约 25 ms），前缀高度重复的名字上尤其明显，若后续要接入 exchange，需要先 profile 并优化 encoder。DictBitPack 总体约 0.25 GB/s，也低于 LZ4 的 0.47 GB/s，瓶颈在建字典和 sidecar/物化开销。

按上一篇的盈亏线 `R_codec × (1 − 1/r)` 粗算，全部字符串列上 LZ4 的临界每核带宽约 **205 MB/s/核**，FSST 只有约 **65 MB/s/核**（仅 body 约 79）；在可建字典列上 LZ4 约 **322 MB/s/核**，FSST 约 **97 MB/s/核**，DictBitPack 约 **236 MB/s/核**。和整数编码“吞吐高于 LZ4、把盈亏线上移”不同，当前字符串编码是“压缩率更高、但吞吐更低”，只适合极低带宽链路或优先追求 wire bytes 的场景；要在 exchange 里用它们替代 LZ4，还需要先优化字典构建与 FSST 编码。

这也是为什么 exchange 第一版先把 **LZ4 本身**接入为字符串列编码：它在 TPC-H 字符串上吞吐最高、已有实现和验证路径，而 DictBitPack / FSST 先作为后续优化候选。

### 把微基准代回盈亏公式：哪些机型能回本？

上一篇给出的判据是 `B/c < R_codec × (1 − 1/r)`，其中 `R_codec = 1 / (1/R_comp + 1/R_decomp)`。那篇里原 LZ4 的生产实测是 `r = 2.42×`、`R_codec ≈ 475 MB/s/核`，盈亏线为 **279 MB/s/核（约 2.23 Gbps/核）**。把上面的微基准常数代进去，可以看到整数编码和字符串编码的收益差距悬殊：

| 编码 | 压缩率 r | `R_codec` | 盈亏线 `R_codec × (1 − 1/r)` | 相对原 LZ4（279） |
| --- | ---: | ---: | ---: | ---: |
| LZ4（上一篇生产实测） | 2.42× | 475 MB/s | **279 MB/s/核** | 1.0× |
| LZ4（列微基准参照） | 2.04× | 320 MB/s | 163 MB/s/核 | 0.6× |
| ForBitPack | 5.32× | 1790 MB/s | **1454 MB/s/核**（11.6 Gbps/核） | **5.2×** |
| DeltaBitPack | 10.63× | 1300 MB/s | **1178 MB/s/核**（9.4 Gbps/核） | **4.2×** |
| PforFastLanes1024 | 5.32× | 1940 MB/s | **1575 MB/s/核**（12.6 Gbps/核） | **5.7×** |
| RLE | 3.19× | 660 MB/s | 453 MB/s/核 | 1.6× |
| DictBitPack（字符串，可建字典列） | 18.23× | 250 MB/s | 236 MB/s/核 | 0.85× |
| 列级 LZ4（字符串，25 列合计） | 2.24× | 370 MB/s | 205 MB/s/核 | 0.73× |
| FSST（字符串，含训练/表） | 2.89× | 100 MB/s | 65 MB/s/核 | 0.23× |

（表中 RLE 仅参与微基准与盈亏线对照，尚未接入 exchange 列编码。）

分水岭很清楚：**整数编码的 `R_codec` 是原 LZ4 实测常数（475 MB/s/核）的约 2.7–4.1 倍（对比同批列微基准 LZ4 的 320 MB/s/核则为约 4–6 倍），压缩比又更高，两项一起把盈亏线推到 1.2–1.6 GB/s/核；字符串侧的 DictBitPack / FSST 吞吐都低于 LZ4，压缩率再高，`1 − 1/r` 的收益也最多趋近 1，所以盈亏线反而更低。** 例如 DictBitPack 虽然能到 18.23×，但 `1 − 1/18.23` 也只有 0.945，吞吐 250 MB/s 把它压到了 236 MB/s/核。字符串列之间的差异也很大：长低基数字符串的字典编码可以到数百 MB/s/核（如 `l_shipinstruct` 约 343 MB/s/核），1 字节枚举则只有约 35 MB/s/核，不能只看聚合值。

对照上一篇《Shuffle 压缩这笔账》中的机型选择。给定 `B/c` 时最低回本压缩比是 `r* = 1 / (1 − (B/c)/R_codec)`，只在 `B/c < R_codec` 时有解；超过 `R_codec` 就是“压成 0 字节也不回本”的零字节墙。下表沿用上一篇的机型；字符串列里，`Dict` 指 11 个可建字典列上的 DictBitPack（`R_codec` 250 MB/s），`列 LZ4` 指全部 25 列上的列级 LZ4（370 MB/s），两者 `r*` 均按各自测得的吞吐计算：

| 机型 / 链路 | `B/c` | LZ4（原生产常数） | For / Delta / Pfor 整数列编码 | 字符串列编码（按上述微基准） |
| --- | ---: | --- | --- | --- |
| `i8g.xlarge` 突发积分耗尽（2.33 Gbps / 4 核） | 73 MB/s/核 | 划算：需 r ≥ 1.18×，实际均值 2.42× | 非常划算：r* 只需 1.04×–1.06× | Dict/列 LZ4 划算；FSST 需 3.70×，实际 2.89× 仍不够 |
| 常规大规格（12.5 Gbps / 16 核） | 98 MB/s/核 | 划算：需 r ≥ 1.26× | 非常划算：r* 1.05×–1.08× | Dict/列 LZ4 可回本；FSST 几乎撞墙（r* 约 50×） |
| 约 1.2 Gbps/核 | 150 MB/s/核 | 划算：需 r ≥ 1.46× | 非常划算：r* 1.08×–1.13× | Dict/列 LZ4 可回本；FSST 无解 |
| 上一篇盈亏线 | 279 MB/s/核 | 临界：需 r ≥ 2.42×，重题开始亏 | 仍很有余地：r* 1.17×–1.27×，实际 5.3×–10.6× | 列 LZ4 需 4.07× > 实际 2.24×；Dict/FSST 无解 |
| `4 × i8g.xlarge`（9.93 Gbps / 4 核） | 310 MB/s/核 | 需 r ≥ 2.88× > 均值 2.42×（对应上一篇常开压缩变慢 6.4%） | **明确划算**：r* 1.19×–1.31×，远低于实际 5.32×–10.63×；RLE 需 1.89×，实际 3.19× 也能小赚 | Dict/FSST 已越过零字节墙；列 LZ4 需 6.17× > 实际 2.24× |
| `2 × c7gn.2xlarge`（37.70 Gbps / 8 核） | 589 MB/s/核 | **无解**：`B/c > R_codec`，压成 0 字节也不回本 | **仍然划算**：Pfor 需 1.44×、For 1.49×、Delta 1.83×，实际 5.3×–10.6× | 均越过零字节墙，按纯 CPU 账不应压 |
| `2 × i8g.large`（9.93 Gbps / 2 核） | 621 MB/s/核 | **无解**：`B/c > 475` | **仍然划算**：Pfor 需 1.47×、For 1.53×、Delta 1.91× | 均越过零字节墙 |
| 本次两机 50 Gb/s（每机 8 线程均摊） | 约 781 MB/s/核（估） | 无解 | Pfor/For 需约 1.7–1.8×、Delta 需 2.5×，实际 5.3×–10.6× 仍高于要求 | 均无解 |

（估）该行按每机 8 个 worker 线程均摊估算，且 Coordinator 与 Worker 0 同机、线程数不等同于物理核数，仅作量级参考。

这里最关键的反转发生在高速机型上：在 `i8g.xlarge`（310 MB/s/核）、`c7gn`（589 MB/s/核）和 `i8g.large`（621 MB/s/核）上，LZ4 要么在均值上已经入不敷出，要么直接撞上“零字节墙”，但换成整数列编码后，盈亏线被推到 1.18–1.58 GB/s/核，要求的最低压缩比只需要约 1.2×–1.9×，而 TPC-H 整数列实际能到 5.3×–10.6×，余量非常大。反过来，**当前字符串编码不会把高速机型的压缩边界往外推**；它在 `i8g.xlarge` 及更快的链路上，按纯 CPU/带宽模型通常不应作为默认压缩，主要价值是在确实需要压缩的慢链路上按列处理字符串，并配合整数列覆盖跳过整块 LZ4。

这个模型假设 CPU 已被算子吃满且网络在关键路径上；实际 wall time 还受扫描、IO、算子和传输重叠以及 Auto 选码开销影响。后面的两机实测正说明这个前提有多关键：在 50 Gb/s 链路上，字节数明显下降，但 wall time 基本持平，更直接的节省体现在整块压缩 CPU 的下降上。

## 在 GooseFrame 里加入整数与字符串列编码

这次我们在 exchange 的列格式里增加了四种列编码标签：

| Tag | 编码 | 适用列 |
| ---: | --- | --- |
| 4 | `ForBitPack` | 整数 / 日期 / 收窄到 `i64` 的 Decimal / `UInt64` |
| 5 | `DeltaBitPack` | 有符号整数类 |
| 6 | `PforFastLanes1024` | 至少 1024 行的有符号整数类（大 batch） |
| 7 | `Lz4` | `Utf8` / `Binary` 字符串列 |

编码逻辑复用了存储层的现有实现，而不是在 exchange 里再抄一份。`goose-vector` 通过 `WireColumnCodec` trait 注入 codec，`goose-format` 提供统一的选择、编码和解码门面，`goose-io` 负责安装实现，保持 crate 之间原有的依赖边界。

选择策略上，我们的原则仍是“能省才用”：

- 整数列编码支持 `Int8/16/32/64`、`UInt8/16/32`、`Date32`、`TimestampMicros`、可收窄到 `i64` 的 `Decimal128`，以及 `UInt64` 的 FOR；对列取首页、中间页、末页最多三个 4,096 行的区间采样，按编码后的 body 大小选择候选，最终整列编码后必须至少缩小 12.5% 才采用，否则回退 `FLAT`；
- 字符串列支持 `Flat` 和 `Dictionary` 形式的 `Utf8` / `Binary`：`Flat` 直接尝试列级 LZ4；`Dictionary` 列会同时评估原字典表示与 flatten 后的 LZ4 候选，取 wire 更小者。若保留字典表示，则该列不视为已覆盖，让整 chunk LZ4 fallback 保住压缩率；若 LZ4 获胜，解码为 Flat，值完全一致；
- 字符串 LZ4 复用存储的 plain string body（长度 bitpack + payload），外层 body 为 `[uncompressed_len: u32][lz4 block]`；只有压缩后严格小于真实 FLAT 序列化大小才采用（与整数编码不同，这里没有 12.5% 门槛），Flat 列否则回退 `FLAT`，Dictionary 列回退原字典表示；
- 编码、类型转换失败或时间戳转纳秒溢出时回退 `FLAT`，不影响查询正确性；字符串解码会校验声明的解压长度、实际解压长度、UTF-8 以及 chunk/帧的 `decoded_column_bytes` 预算，在分配前拒绝畸形或超额的 body。

为了让接收端在解压前就能预留内存，chunk 头新增了 `COLUMN_ENCODED_CHUNK_FLAG` 标志位和 8 字节的 `decoded_column_bytes` 提示；该提示现在也会计入字符串列解压后的真实 payload、views 和 scratch，解码前拒绝超过预算或与实际解码量不符的 hint。协议布局版本也同步升级，避免新旧 worker 混跑。

最后是把策略接进现有体系：

- 新增 `shuffle_column_encoding` 配置，使用紧凑的 allowlist 字符串：`auto` 默认允许 `integer=for,delta,pfor;string=lz4`，`off` 作为列编码的 kill switch（只关列编码，原有整 chunk LZ4 策略不变），也支持 `integer=...;string=...` 只启用部分列编码；
- 复用原有 `shuffle_compression` 的链路 gate，不额外发明一套链路判断；
- 新增 shuffle 指标：`column_encoded_columns`、`column_raw_bytes`、`column_encoded_bytes`、`column_encode_cpu_ns`、`column_decode_cpu_ns`。

chunk 级策略也做了对应调整：Frame 编码时记录未覆盖的实质性列；当 chunk 中所有实质性列都被列编码覆盖（整数 codec / 字符串 LZ4，`Constant`/`Null` 无需覆盖）时，发送端跳过整块 LZ4；只要存在未覆盖列（例如 `string=none`、LZ4 收益不足回退 FLAT、字典候选保留），仍保留整 chunk LZ4 fallback。跳过整块压缩这个决定本身不需要新增 chunk flag：未设置 `COMPRESSED_CHUNK_FLAG` 本身就是接收端可识别的未压缩状态（上面提到的 `COLUMN_ENCODED_CHUNK_FLAG` 只是用来携带解码预算提示）。因此下面的实验测量的是“列编码覆盖后不再重复压整块 chunk”的端到端效果，而不是两个压缩层无条件叠加。

## 两机 + rustfs：TPC-H SF100 实测

### 环境与方法

为了验证真实跨机 exchange，而不再只是单机 loopback，我们搭了这样一套环境：

- Coordinator：`10.2.12.81`（与 Worker 0 同机）
- Worker 0：`10.2.12.81`，8 threads
- Worker 1：`10.2.12.79`，8 threads
- 存储：自建 S3 兼容对象存储 rustfs（`http://10.2.12.81:9000`），数据为 `s3://jayson/parquet/tpch_100/` 的 TPC-H SF100 Parquet
- Shuffle：`direct-tcp`，通过两台机器间的 bond1 网络交换，约 50 Gb/s，RTT 约 0.08 ms
- 每次 policy 重启 coordinator 和两个 worker；每个 query 做 1 次 warmup，再跑 3 次取中位数
- 数据规模：SF100，8 张表约 33 GiB

测试的三个 workload（2 道 TPC-H 题 + 1 个合成 query）：

1. `exchange_int`：对 `lineitem` 按 `l_partkey` 做高基数聚合，结果再用外层聚合收敛成 1 行，用来模拟“纯整数 key exchange + 小结果输出”：

```sql
SELECT COUNT(*) AS part_groups, SUM(qty) AS total_qty, SUM(cnt) AS total_rows
FROM (
    SELECT l_partkey, SUM(l_quantity) AS qty, COUNT(*) AS cnt
    FROM lineitem
    GROUP BY l_partkey
) t;
```

2. `q09`：经典的六表 join + 聚合；
3. `q18`：lineitem 上的高基数聚合 + join。

所有 policy 的输出行哈希完全一致，且 profile 显示 `routing_mode = DistributedCluster`、两个 worker 都参与了 fragment 执行和 shuffle。

### 结果

下表列出主线对照：`raw`（不压缩、不列编码）、`lz4`（只开 LZ4）、`int_only`（`shuffle_column_encoding=integer=for,delta,pfor;string=none`）和 `auto`（`shuffle_column_encoding=auto`：整数三种 + 字符串 LZ4，列覆盖时跳过整 chunk LZ4）。除 `raw` 外其余三者仍保留整 chunk LZ4 作为 fallback，`auto` 只在所有实质性列都被覆盖时才跳过它。表中“实际发送 wire bytes”是跨机实际发出的字节数；“列编码 raw → encoded”只统计被列编码覆盖的那些列的平面序列化大小与编码后 body 大小（不是整 chunk/整条 query 的总字节，所以当部分 chunk 仍走整 chunk LZ4 fallback 时两者不相等）。时间为 3 次测量的中位数（括号内为最小–最大值）。

| Query | Policy | 实际发送 wire bytes | 相对 raw | 列编码 raw → encoded | wall median（min–max） |
| --- | --- | ---: | ---: | ---: | ---: |
| `exchange_int` | raw | 641.5 MB | 1.000× | — | 8.86 s（8.13–9.46） |
| | lz4 | 228.9 MB | 0.357× | — | 8.86 s（8.76–8.92） |
| | int_only | 116.9 MB | 0.182× | 640.7→115.4 MB（5.55×） | 8.39 s（8.27–12.59） |
| | **auto** | **116.9 MB** | **0.182×** | 641.2→115.5 MB（5.55×） | **8.18 s（7.84–10.13）** |
| `q09` | raw | 2886.0 MB | 1.000× | — | 10.88 s（10.62–13.07） |
| | lz4 | 1401.4 MB | 0.486× | — | 11.30 s（10.39–11.36） |
| | int_only | 879.7 MB | 0.305× | 3450.1→952.1 MB（3.62×） | 11.03 s（11.00–12.97） |
| | **auto** | **819.0 MB** | **0.284×** | 3974.4→1075.6 MB（3.69×） | **10.92 s（10.62–12.55）** |
| `q18` | raw | 1804.9 MB | 1.000× | — | 9.85 s（9.57–9.92） |
| | lz4 | 651.0 MB | 0.361× | — | 9.92 s（9.86–10.09） |
| | int_only | 421.8 MB | 0.234× | 1800.3→416.9 MB（4.32×） | 9.82 s（9.67–10.16） |
| | **auto** | **422.3 MB** | **0.234×** | 1800.1→417.5 MB（4.31×） | **9.77 s（9.74–10.65）** |

相比于只开 LZ4，`auto` 的实际发送量在三条 query 上分别再降 **48.9%**（`exchange_int`）、**41.6%**（`q09`）、**35.1%**（`q18`）；相比完全不压缩的 raw，整体降到 0.18–0.28×，约 3.5×–5.5×。

更有意思的是压缩 CPU 的变化。`int_only` 的纯整数 chunk 已经能跳过整块 LZ4，但 `q09` 因为还有字符串列未覆盖，仍会触发整 chunk LZ4；`auto` 把字符串也纳入列编码后，整块压缩几乎消失：

| Query | Policy | chunk compress CPU | column encode CPU | column decode CPU |
| --- | --- | ---: | ---: | ---: |
| `exchange_int` | lz4 | 1337 ms | — | — |
| | int_only | 5 ms | 1079 ms | 297 ms |
| | auto | **5 ms** | 1061 ms | 259 ms |
| `q09` | lz4 | 10650 ms | — | — |
| | int_only | 1663 ms | 6843 ms | 1462 ms |
| | auto | **117 ms** | 7963 ms | 2092 ms |
| `q18` | lz4 | 3932 ms | — | — |
| | auto | **2.6 ms** | 2981 ms | 876 ms |

（表中 CPU 为各 policy 运行期间累计的 CPU 时间，单位 ms；chunk LZ4 解码 CPU 未在表中单列，未列出的组合本次也未单独采集。）

和同一轮的 `int_only` 相比，`q09` 的 wire bytes 从 879.7 MB 进一步降到 **819.0 MB**，chunk compress CPU 从 1.663 s 降到 **0.117 s**；`q18`（421.8 → 422.3 MB）和 `exchange_int`（116.9 MB）的 wire bytes 基本持平，而 `auto` 的 chunk compress CPU 分别只有 **2.6 ms / 5 ms**。换句话说，字符串 LZ4 把 `q09` 残差中的字符串也覆盖掉了；而 `q18`/`exchange_int` 的主要收益已经不在整块 LZ4，而在避免为已编码的整数列重复压整块。

我们也跑了三个整数单候选 allowlist 组合（字符串仍保留 LZ4）和自动选码 `auto`。强制模式下，`q09` 走 `integer=pfor;string=lz4` 时发送 816.9 MB、`integer=for;string=lz4` 为 824.3 MB、`integer=delta;string=lz4` 为 838.3 MB，与 `auto` 的 819.0 MB 处于同一量级；`q18` 分别约 421–440 MB，`exchange_int` 约 117–124 MB。但 `auto` 需要评估多个候选，列编码 encode CPU 明显更高（以下数字仅含 encode，不含 decode）：`q09` 的 `auto` 约 7.96 s，而强制 `for/delta/pfor` 约 4.37–5.65 s；`q18` 则是 2.98 s 对 1.44–2.02 s。

另外还跑了一组 `shuffle_compression=auto + shuffle_column_encoding=auto` 的按 peer 自适应压缩实验。在 50 Gb/s 跨节点链路 + rustfs 扫描压力下，per-peer 链路 gate 的判定在多次运行之间出现波动：`exchange_int` 三次发送量为 116.9 / 379.2 / 379.3 MB，`q09` 为 804.4 / 1771.2 / 1805.6 MB，`q18` 为 1110.2 / 1110.9 / 1117.8 MB，基本落在 `auto` 与 `raw` 之间（`q09` 首轮 804.4 MB 与 `auto` 的 819.0 MB 基本相当），说明部分链路开启了列编码、部分没有。我们把它列为后续工作，而不是这篇的确定收益。

### 怎么看这些结果

第一，**列编码的类型覆盖从整数扩展到字符串后，wire bytes 继续明显下降**：相对只开 LZ4，三条 query 的发送量再降 35%–49%；相对完全不压缩的 raw 降到 0.18–0.28×（约 3.5×–5.5×），逐条数字见上表。

第二，**列覆盖后跳过整 chunk LZ4 的收益在 CPU 上比在 wire bytes 上更明显**。`exchange_int`/`q18` 这类主要已被整数 codec 覆盖的 chunk，继续整块 LZ4 只能再省零点几个百分点甚至几乎不省，却要付出可观的压缩 CPU；跳过之后 chunk compress CPU 降到毫秒级。`q09` 则是字符串 LZ4 先覆盖掉原来留给整块 LZ4 的残差，既把 bytes 从 879.7 MB 压到 819.0 MB（`int_only` → `auto`），又把 chunk compress CPU 从 1.663 s 降到 0.117 s；代价是列编解码 CPU 有所上升——仅按表中三项加总，`q09` 从 9.97 s 变为 10.17 s（约 +2%），若再计入被省掉的整块 LZ4 解码 CPU，总体大致持平。`int_only` 的对照说明：如果字符串没有列级编码，整块 LZ4 fallback 仍然必要。

第三，**50 Gb/s 链路上的 wall time 收益仍有限，这正好说明上一篇模型的前提有多关键**。这个模型假设 CPU 已被算子吃满、网络在关键路径上；而这条跨机链路带宽很高，查询的主要时间花在 rustfs 读取、扫描、join/聚合等 CPU/IO 工作上，网络并非瓶颈。wire bytes 降了几倍，`auto` 相对 `lz4` 的 wall time 中位数差只有约 1.5%–7.7%，且 min–max 区间大幅重叠，大多落在测量噪声里；如果把链路换成受限跨 AZ 或慢速网络，字节节省更可能转化为真实 wall-clock 收益。

第四，**`auto` 的 CPU 成本仍是明确的优化点**。自动选码需要采样多个候选编码；字符串 LZ4 让选中的编码收益更高，但候选评估本身仍消耗可观 CPU。后续可以考虑降低候选评估成本、缩小采样范围，或者利用列级统计信息直接剪枝候选。per-peer 链路 gate 在 50 Gb/s 链路 + rustfs 扫描压力下的波动也仍需排查。

## 还没做完的事

这次只完成了第一轮闭环，离“可以在生产集群默认开启”还有几件事：

1. **只测了 3 个 workload（2 道 TPC-H 题 + 1 个合成 query）**。目前只覆盖 `exchange_int`、`q09`、`q18`，还没有跑 TPC-H SF100 其他 20 道题，也没有跑 TPC-DS SF100 的 99 道题。全量 121 道题（TPC-H 22 + TPC-DS 99）的收益分布、计划差异和压缩率变化需要用同一套方法补齐。
2. **还没有 AWS S3 + 跨 AZ / 限速链路的真实数据**。本次是同一内网的两台机器 + rustfs，链路 50 Gb/s、RTT 0.08 ms；还需要在真实 AWS S3、跨 AZ、带宽受限或 object-store shuffle 场景下验证。尤其是 object-store shuffle 模式下，请求延迟和范围读取的行为与 direct-TCP 完全不同。
3. **Float/Double 仍未验证，字符串还需要继续优化和扩展**。字符串列已经接入列级 LZ4（Flat + Dictionary），并在所有实质性列都被覆盖时跳过整 chunk LZ4；但 `DictBitPack`/FSST 的等效吞吐目前仍低于 LZ4，需要先优化再判断是否值得加入列编码候选。浮点列方面，存储里已有 ALP/ALPFloat，但仍需补 microbenchmark 和 exchange 接入验证。整数列的结论不能直接推广到浮点和字符串。
4. **继续优化 Auto 选码和 per-peer 链路 gate**。覆盖式跳过整 chunk LZ4 已经落地并在实验中验证，但 Auto 仍需评估多个列编码候选；后续包括降低候选评估 CPU、排查 per-peer 链路 gate 在高速链路 + rustfs 扫描压力下判定波动的原因。一个值得探索的方向是：能否让 `GooseFrame` 格式或上游内存数据结构提前携带（或复用已有的计算）列级统计信息，比如值域 `min/max`、相邻差值范围、离群值比例、长游程等。
    - 拿到这些信息后，`auto` 可以跳过明显不合适的候选——例如值域跨度接近打满 64 bit 时跳过 FOR，离群值比例超过 patch 上限时再跳过 PFOR；对近似单调、差分范围很小的列优先尝试 DeltaBitPack，只在必要时再做局部采样验证。
    - 同样，per-peer 链路 gate 也可以利用列级统计更早地估计编码收益，而不必等到实际编码后才看到结果。

## 结语

上一篇博客的核心结论是：**压缩是否划算，取决于每条链路的每核带宽和编解码吞吐之间的竞争**。这篇的结果补充了另一半：当 shuffle 数据是列式格式时，通用 LZ4 并不是唯一的压缩手段。整数列利用值域和相邻差值结构走 FOR/Delta/PFOR，字符串列使用列级 LZ4；当一个 chunk 的实质性列全部被列编码覆盖时，就跳过整 chunk 的通用 LZ4，不再为已被覆盖的列重复支付压缩 CPU。两者合起来既在 LZ4 基础上把 wire bytes 再降 35%–49%（相对 raw 约 3.5×–5.5×），也把压缩工作放到了真正需要它的列上。

但类型感知编码同样不是“无脑开就赢”：它需要按数据形态选择、在收益不足时回退、控制 Auto 选码的评估成本，并且最终是否转化为 wall time 收益，仍然取决于链路带宽、CPU 预算和查询计划。下一步我们会把完整 TPC-H/TPC-DS、AWS S3 跨 AZ 场景以及浮点类型、字符串的字典/FSST 编码补齐，再看它在生产链路中的真实边界。
