---
title: "零改 C++：我们在 duckdb-scales-zero 上用纯 SQL 搓出了一套三层跨 Stage Runtime Filter"
date: 2026-12-14
order: 10
author: [goosedb-team]
hideAuthor: true
editorial: true
readingTime: "10 min read"
tags: [distributed, execution, benchmarks, sql]
summary: "在 16 台 AWS Graviton4 机器上用未改一行 C++ 的 DuckDB 2.0.1 跑 1 TB TPC-H：仅靠 RETURN_STATS Min/Max、SEMI JOIN 借壳与纯 SQL 64-bit Blocked Bloom（加饱和熔断与 AQE 动态广播），把 833.6 GiB S3 Shuffle 硬生生砍掉 67.4%（追平 GooseDB 原生 S3 Shuffle），峰值内存降 42.1%——可追平 Shuffle 字节数之后，总耗时依然慢了 1.84 倍。"
translation: /blog/2026/pure-sql-runtime-filter
outline: [2, 3]
aside: true
sidebar: false
prev:
  text: "动手复现一个山寨版：用纯 Python 和 DuckDB 2.0.1 搭出 duckdb-scales-zero"
  link: /zh/blog/2026/duckdb-scales-zero
next:
  text: "Shuffle 压缩的下一笔账：列级别做类型感知编码"
  link: /zh/blog/2026/shuffle-column-encoding
---

我们在 16 台 AWS 机器上用未改一行 C++ 的 DuckDB 2.0.1 跑了一遍 1 TB TPC-H：全套 22 道题一共往 S3 写了 833.6 GiB 的 Parquet 中间文件，其中光 Q17 一道题就倒出 103.6 GiB，只为了在下一个 stage 把其中 99.8% 全扔掉。于是我们用纯 SQL 的位运算、`bit_or()` 和 `SEMI JOIN` 搓了一套三层跨 stage runtime filter，把整个集群的 S3 shuffle 流量硬生生砍掉 67.4%（单轮少写 561.7 GiB），连单任务峰值内存也降了 42.1%。**可真正的反转在后半段：就算把 S3 shuffle 字节数压到比原生分布式引擎还低，总耗时依然慢了 1.84 倍。**

整套实验跑在我们复现的开源原型 [duckdb-scales-zero](https://github.com/leiysky/duckdb-scales-zero) 上，没有动过一行 DuckDB C++ 源码。如果你也好奇“靠拆 SQL 传 Parquet”这种无状态分布式架构到底能被 SQL 技巧逼到什么极限、又会在哪里一头撞上物理墙，这篇就是完整的拆解和 1 TB 实测账本。

## 为什么“拆 SQL 传 Parquet”会把 S3 淹死

单机 DuckDB 在内存里跑 Join 时，其实自带一套很成熟的 runtime filter：Build 侧建完哈希表，顺手把键值范围或小集合推给 Probe 侧的扫描算子，不需要的行在读盘阶段就直接剪掉了。可一旦把一条大查询切成多个互相独立的 stage，中间只靠 S3 上的 Parquet 文件接力，这套机制就在第一个 `COPY ... TO 's3://...'` 的边界上断得一干二净。

每个 stage 都是一个活在自己进程里的单机 DuckDB。扫描 `lineitem` 的 stage 根本不知道隔壁扫描 `part` 的 stage 刚刚过滤掉了 99.9% 的商品，它只能老老实实把 60 亿行按 Join 键做哈希分桶、编码成 Snappy Parquet、上传到 S3，等下游 Join stage 把这些文件全拉回来，再把绝大部分行扔进垃圾桶。

在 16 台 `i8g.2xlarge`（128 vCPU / 1 TiB 内存，冷读 231 GiB SF1000 S3 Parquet）的基线实测里，这种盲目搬运的代价非常直观：全套 22 题总耗时 879.24 秒，累计写入 S3 的中间结果高达 833.62 GiB。更扎眼的是，流量高度集中在 5 道重 Join 题（Q05、Q09、Q17、Q18、Q21）上——这 5 道题单拎出来就占了 482.76 GiB，超过整套 benchmark 的 57.9%，光跑它们就要花掉 388.37 秒。

说起来，在“一切皆 SQL 切片”的架构里用 SQL 层自己算过滤器，倒也不是我们拍脑袋发明的野路子。Google BigQuery 团队早在 PVLDB 2021 的论文 *Big Metadata: When Metadata is Big Data* 里就提过类似的做法：为了不破坏无状态 worker 与存储解耦的边界，宁可把 Bloom filter 物化到 SQL 执行层里去算。那我们索性沿着这条路走到底，看看只靠未魔改的 DuckDB SQL 和 S3 Parquet，能不能把跨 stage runtime filter 做到实战可用。

<DdzRfArchWidget lang="zh">
  三层纯 SQL Runtime Filter 与 AQE 数据流，及 Tier 2 的 64-bit Blocked Bloom 位切分。
</DdzRfArchWidget>

## 第一层：白嫖 `RETURN_STATS` 的 Min/Max 下推

最偷懒也最诱人的思路是：既然不想多读 S3，那能不能一分钱 I/O 都不花，顺手把 Build 侧的边界捞出来？

还真可以。先把非对称 Join 的调度顺序翻过来，让 Build stage 先跑完，再放行 Probe stage。DuckDB 写 Parquet 时支持 `COPY (...) TO ... (FORMAT parquet, RETURN_STATS)`，写完文件会直接把每一列的 `min`、`max`、`num_values` 和 `null_count` 返回给调用方，零额外 S3 读取。Coordinator 只要把所有 Build task 提交上来的统计合并一遍，就能立刻拿到两样东西。

如果 Build 侧非空行数为 0，Probe stage 连 S3 都不用碰，直接短路返回空表。如果非空，且 Join 键属于严格有序、没有 NaN 语义歧义的类型（整数、`DECIMAL`、`DATE`、`TIMESTAMP`，同时校验 `min_is_exact` 和 `max_is_exact` 均为真），就把 `WHERE k IS NOT NULL AND k >= global_min AND k <= global_max` 套在 Probe stage 的最内层 SQL 上，让 DuckDB 自己把条件一路推到 `read_parquet` 的 Row Group 统计裁剪里。

听起来几乎是免费的午餐。可我们把这层单独拉到 1 TB Top-5 重 Shuffle 题上一测，结果相当冷静：5 题总耗时从 388.37 秒微降到 386.01 秒（只快了 0.6%），S3 shuffle 总量从 482.76 GiB 降到 482.40 GiB（只省了 0.1%）。

原因一点也不神秘。TPC-H 的主键和外键都是均匀分布的自增整数，像 `p_brand = 'Brand#23'` 或 `o_orderdate` 过滤完之后，剩下来的 `partkey` 依然从头撒到尾，全局 `[min, max]` 几乎还是 `[1, N]`，Row Group 根本剪不动。更糟的是，为了等 Build 先跑完拿统计，原本可以并行跑的左右分支被迫串行化——在 Q09 上，纯 Min/Max 没剪掉哪怕 1 MiB 的 shuffle（155,957 MiB 对 155,958 MiB），反倒因为丢掉分支并行度，让单题耗时从 101.72 秒倒退到 111.14 秒，净亏 9.42 秒。

免费的午餐没剪动几行数据，还得继续往下挖。

## 第二层：用 `SEMI JOIN` 借壳劫持 DuckDB 自己的过滤器

既然区间边界剪不动均匀键，那针对过滤后其实很小的 Build 侧，我们何必自己重新造轮子？

以 Q17 为例，2 亿行的 `part` 表经过品牌和容器条件过滤后，只剩下 199,303 行，总计 1.06 MiB。单机 DuckDB 内部原本就有极快的向量化 Hash Semi-Join，而且会对着 `read_parquet` 扫描自动下推内部的动态过滤器和 IN-list。我们改不了它的 C++ 源码，但完全可以把这批 key 喂成一张极小的单列 Parquet，用一句 `SEMI JOIN` 借壳把 DuckDB 内核里的 C++ 过滤器唤出来。

具体做法很简单：当 Build stage 提交后的实际行数不超过阈值（默认 200 万行）时，如果它分桶碎成了超过 8 个文件，Coordinator 就用本地 DuckDB 跑一句去重压实：

```sql
COPY (
  SELECT DISTINCT "partkey" AS __dd_rfk0
  FROM read_parquet([...])
  WHERE "partkey" IS NOT NULL
) TO 'rf_keys_0.parquet' (FORMAT parquet, COMPRESSION SNAPPY);
```

在 Q17 上，这步耗时 0.55 秒，产出的单个 key 文件只有 1.04 MiB。随后给所有 Probe worker 下发的 SQL，外层直接包上一句：

```sql
SELECT p.*
FROM ( /* 原 Probe stage SQL，内层已带上 Tier 0 的 NOT NULL / Min-Max */ ) AS p
SEMI JOIN (
  SELECT __dd_rfk0 FROM read_parquet('s3://.../rf_keys_0.parquet')
) AS r
ON p."l_partkey" = r.__dd_rfk0;
```

没有假阳性，没有位图近似，也没有写一行 C++。每个 Probe worker 拉下那 1.04 MiB 的 key 文件，DuckDB 优化器自己把它建成小哈希表并把动态过滤推到 60 亿行 `lineitem` 的 S3 扫描上。结果 Q17 的 S3 shuffle 从 103.6 GiB（106,042 MiB）断崖式跌到 0.15 GiB（153 MiB）——整整砍掉 99.86%（693 倍削减），单题耗时从 74.23 秒压到 29.42 秒，快了 2.52 倍。

## 第三层：纯 SQL 64-bit Blocked Bloom Filter，与它撞上的饱和悬崖

`SEMI JOIN` 借壳对百万级以内的 Build 侧堪称降维打击，可一碰到 Q05、Q08、Q09、Q03 这类 Build 侧有几千万甚至上亿行的中大型 Join，把几千万条原始 key 压成单文件广播给 16 台机器，本身就成了一场新的 shuffle。

这时候只能上概率数据结构：在纯 SQL 里手搓一个 64-bit word Blocked Bloom Filter。

关键在于不要把位图拆成几亿行 `(bit_pos)`——那样 Parquet 根本存不下。而是把每 64 个相邻 bit 打包进一个 `UBIGINT`，用 DuckDB 自带的 `hash()`、位移和 `bit_or()` 聚合直接拼出压缩位图。对于任意单列或复合键 `h = hash(k1, k2, ...)`，我们把低 12 位拆成两组 6 位偏移，在同一个 64-bit word 里同时点亮两个 bit；再把第 12 位往上的部分拿来做 word 索引 `w`：

```sql
-- Build worker 侧：趁刚写出的局部输出文件还在本地 NVMe 上，顺手生成本地 Bloom（零额外 S3 读）
COPY (
  SELECT
    CAST((__h >> 12) & 4194303 AS UINTEGER) AS w,
    bit_or(
      (CAST(1 AS UBIGINT) << (__h & 63))
      | (CAST(1 AS UBIGINT) << ((__h >> 6) & 63))
    ) AS bits
  FROM (
    SELECT hash("key_col") AS __h
    FROM read_parquet([...])
    WHERE "key_col" IS NOT NULL
  )
  GROUP BY 1
  ORDER BY 1
) TO 'rf_bloom_0.parquet' (FORMAT parquet, COMPRESSION SNAPPY);
```

在 1 TB 集群上，我们取 `W = 4,194,304`（2²² 个 64-bit word，总计 2.684 亿 bit，原始位图 32 MiB；存成 `(w UINTEGER, bits UBIGINT)` 的 Snappy Parquet 约 35.5–48.0 MiB）。16 台 Build worker 趁着自己刚写出的输出文件还在本地盘上热乎着，各自算一份局部 Bloom 上传；Coordinator 在 0.8–2.2 秒内用一句 `SELECT w, bit_or(bits) AS bits FROM ... GROUP BY 1 ORDER BY 1` 把 16 份局部文件按位 OR 合并成一个全局排序好的 Bloom Parquet。

到了 Probe 侧，过滤就变成了一次针对这张小位图表的等值 Join 加位与判断：

```sql
SELECT bp.*
FROM (
  SELECT
    bh.*,
    CAST((__h >> 12) & 4194303 AS UINTEGER) AS __rfw,
    ((CAST(1 AS UBIGINT) << (__h & 63))
      | (CAST(1 AS UBIGINT) << ((__h >> 6) & 63))) AS __rfm
  FROM (
    SELECT bs.*, hash(bs."probe_key") AS __h
    FROM ( /* 原 Probe SQL */ ) AS bs
  ) AS bh
) AS bp
JOIN read_parquet('s3://.../rf_bloom_0.parquet') AS rf
  ON rf.w = bp.__rfw
WHERE (rf.bits & bp.__rfm) = bp.__rfm;
```

这套纯 SQL 位运算一旦跑起来，威力相当吓人：在 Q05 上，三道 Bloom 边把 S3 shuffle 从 79.2 GiB 压到 9.9 GiB（-87.5%）；在 Q09 上，从 152.3 GiB 压到 41.1 GiB（-73.0%）。光靠“Tier 0 + 纯 SQL Bloom”，Top-5 题的 shuffle 总量就直接从 482.76 GiB 暴跌到 140.25 GiB（-70.9%，单轮砍掉 342.5 GiB），耗时从 388.37 秒降到 270.52 秒。

但别高兴太早——消融实验里立刻冒出了一记响亮的耳光。

对于总位数 `m = 64 W`（2.684 亿 bit）、每键置 2 位的 Blocked Bloom，插入 `n` 个不同键后的理论填充率是 `fill ≈ 1 - exp(-2n / m)`，查询时两位全命中的假阳性率大约是 `fp_rate ≈ fill²`。算一下账就知道什么时候会炸：一旦 `n` 冲到几亿甚至几十亿，位图会彻底填满。

在只开 Bloom、不加熔断的消融档里，这幕真实上演了：
- Q18 的 stage 0 吐出了 15 亿行，合并后的实测 `fill = 1.0000`、`fp_rate = 1.0000`；
- Q21 的 stage 0 吐出了 37.9 亿行，实测 `fill = 1.0000`、`fp_rate = 0.9999`；
- Q09 的 stage 7 吐出了 3.26 亿行，实测 `fill = 0.8854`、`fp_rate = 0.7839`。

所有 bit 全是 1 的 Bloom filter 不会拦下任何一行，但它照样逼着集群花 3.2–3.6 秒生成、上传、合并这张废纸，再逼着 Probe worker 给几十亿行算哈希、做 Join、做位与。结果在纯 Bloom 消融档里，**Q21 反而比不开过滤的基线更慢**（90.80 秒倒退到 91.94 秒，峰值内存依然顶在 13.46 GiB）；Q09 上那张 78.4% 假阳性率的 Bloom 只多省了 1.36 GiB（43,455 对 42,063 MiB），却多拖慢了 3.33 秒。

解法也直接从这组数字里长出来了——两道饱和熔断，再顺手补一笔真 AQE。

第一道熔断放在 Worker 侧：如果按本 task 产出估算的整 stage 行数超过 `128 × W`（`W = 4M` 时约 5.37 亿行，此时 `2n / m > 4`，填充率必定超过 98%），Worker 连局部 Bloom 都不建，直接跳过（Q18 和 Q21 的 stage 0 各自从 3 秒多降到 0.1 毫秒）。第二道熔断放在 Coordinator 侧：合并完全局 Bloom 后，顺手跑一句 `SELECT count(*), avg(bit_count(bits)) / 64.0` 算出精确填充率 `fill = (cnt / W) × (avg_bits / 64)` 和 `fp_rate = fill²`，一旦 `fp_rate > 0.65` 直接丢弃位图、退回 Tier 0（精准拦掉了 Q09 stage 7 那张 78.4% 假阳性率的负收益过滤器）。

顺手加上的 AQE 动态广播则是水到渠成：既然我们已经等 Build stage 提交完了、手握它的精确字节数，只要某条安全 Join 边的 Build 实际产出不超过 8 MiB（比如 Q17 的 1.06 MiB、Q18 的 1.53 MiB、Q21 的 4.62 MiB），Coordinator 就当场把 Build 侧升级成 Broadcast，同时把 Probe stage 从 16 路哈希重分区改成直接 `keep` 输出——既省掉一轮哈希分桶，又把下游聚合/Join 的单任务峰值内存直接腰斩。

<DdzRfAblationWidget lang="zh">
  Top-5 重 Shuffle 题四档消融实测（可切换耗时 / Shuffle / 峰值内存及单题）。
</DdzRfAblationWidget>

最后一行对比纯 Bloom 档尤其值得细看：在 shuffle 字节数几乎没变（140.3 对 141.6 GiB）的情况下，仅仅是加上“小表转 Semi-Join 借壳 + 饱和 Bloom 熔断 + AQE 动态广播”，5 题耗时又硬生生砍掉 28.68 秒（Q21 从 91.94 秒降到 74.11 秒，Q18 从 54.72 秒降到 48.06 秒，Q09 从 54.91 秒降到 51.58 秒），单任务峰值 RSS 从 13.46 GiB 跌到 7.93 GiB。

## 全量 22 题账本：大赚的题，和反亏的题

放到 1 TB TPC-H 全量 22 题上，Auto 模式一共触发了 46 条 runtime filter 边（15 条 Tier 1 Semi-Join、28 条 Tier 2 Blocked Bloom、3 条因饱和熔断退回 Tier 0），外加 12 次 AQE 动态广播升级，全部 22 题逐行精确校验通过。

总账单如下：全套 S3 shuffle 流量从 833.62 GiB 降到 271.88 GiB（削减 67.4% / 3.07 倍，单轮省下 561.74 GiB S3 写入）；总耗时从 879.24 秒降到 696.74 秒（缩短 20.8% / 1.26 倍，省下 182.50 秒）；单任务峰值 RSS 从 13.71 GiB 降到 7.93 GiB（-42.1%）。除了前面提到的 Q17（2.52 倍）和 Q09（1.97 倍），Q22 也从 27.14 秒降到 16.16 秒（1.68 倍，shuffle -77.7%），Q05 从 62.16 秒降到 38.68 秒（1.61 倍），Q08 从 74.01 秒降到 58.81 秒（1.26 倍），Q11、Q12、Q19、Q20 的 shuffle 削减幅度都在 91% 到 99.5% 之间。

但把反亏的题藏起来就不是诚实的工程复盘了。全套 22 题里有几道题不仅没快，还略微变慢，它们恰好暴露了这种架构的真实税率：

- Q02 的 shuffle 砍了整整一半（36.60 GiB → 18.38 GiB，省下 18.22 GiB），总耗时却从 37.58 秒涨到 39.65 秒（慢了 2.07 秒）。原因就在执行图深度上：Q02 有 18 个 stage、273 个 task 和 5 条 RF 边，光 Coordinator 拼装过滤器就串行吃掉了 4.82 秒，加上每条 RF 边强制“先 Build 后 Probe”，把原本并发跑的分支串成了一条长链。
- Q14（15.56 → 17.97 秒）、Q15（17.50 → 20.15 秒）和 Q16（12.58 → 14.79 秒）属于同一种账没算过：它们的基线 shuffle 本身只有 1.8–5.3 GiB，花 1.3–1.7 秒去合并并上传一张 48 MiB 的 Bloom Parquet，再由 16 台 worker 拉下来做一次额外 Join，省下的几百 MiB 写盘时间还不够交过滤器本身的过路费。
- 至于没有任何 RF 边的纯扫描题 Q01（12.25 → 15.25 秒）和 Q06（10.89 → 11.24 秒），多出来的那 3 秒属于不同时间窗口下 S3 Standard 冷读吞吐的自然抖动——跨轮次云上实测的波动区间本来就有这么宽，不能全算在过滤器头上。

## 把 Shuffle 压平之后，为什么还是慢了 1.84 倍？

最耐人寻味的对照，是把这套打满纯 SQL 三层补丁的 `duckdb-scales-zero`，和原生分布式引擎 [GooseDB](https://github.com/GeeseLabs/GooseDB) 放进完全相同的 16 台 `i8g.2xlarge` 集群、冷读同一份 231 GiB SF1000 S3 Parquet，拉成一张表横向比对：

<DdzRfCompareWidget lang="zh">
  同硬件 16 节点 SF1000 全量 22 题对照：总览与逐题 S3 Shuffle 削减。
</DdzRfCompareWidget>

这张表里有两件让人停下来细想的事。

先看成就：仅靠未魔改的 DuckDB SQL 技巧，我们确实把 `duckdb-scales-zero` 的 S3 shuffle 流量从 833.62 GiB 一路压到了 271.88 GiB——甚至比 GooseDB 原生 S3 Shuffle 的 282.9 GiB 还要略低一点。在重度受限于 shuffle 带宽的单题上（比如 Q09），它的耗时也从 101.72 秒追到了 51.58 秒，离 GooseDB S3 Shuffle 的 43.39 秒只差 1.19 倍。

可紧接着看另一面：在总 shuffle 字节数已经完全持平、甚至略占便宜的前提下，GooseDB 走同样普通的 S3 Standard 仍然快出 1.84 倍（379.01 秒对 696.74 秒），走 Direct TCP 流式 shuffle 更是快出 2.83 倍（245.95 秒对 696.74 秒）。差出来的这 318 秒，SQL 技巧已经无能为力，因为它们全卡在两堵结构性的物理墙上。

一堵墙是冷读 S3 的扫描吞吐。看完全没有 shuffle 的 Q01 和 Q06 就够了：GooseDB 靠原生异步合并预取的 S3 reader，分别在 5.85–7.02 秒和 3.64–4.35 秒扫完；DuckDB 走 `httpfs` 需要 12.25–15.25 秒和 10.89–11.24 秒。还没进第一个 Join，单靠读源数据就已经拉开 2.1 到 2.7 倍的差距。

另一堵墙是每个 stage 必须硬交的“重编码 + 屏障”税。原生分布式引擎在 stage 间传递的是带 LZ4 的内部流式帧，runtime filter 是执行器内存里的异步比特数组，Build 完的瞬间直接唤醒同图里的下游算子。而靠拆 SQL 驱动单机进程时，哪怕只剩 153 MiB 数据，每个 stage 依然要完整走一遍“编码 Parquet → 写盘上传 S3 → 写 commit manifest → Coordinator 汇总/拼过滤器 → 下游重新冷拉 Parquet 并重新编译 SQL”的全套仪式，且每条 RF 边都锁死了前后 stage 的串行屏障。所以 18 个 stage 的 Q02，即便 shuffle 砍半也还要 39.65 秒（GooseDB S3 是 8.63 秒，Direct TCP 只有 5.00 秒）；已经把 shuffle 削掉 99.86% 的 Q17，依然要花 29.42 秒（GooseDB S3 是 7.12 秒，Direct TCP 只有 5.33 秒）。

---

回头看这次实验，感觉很像给一辆本来就不让拆引擎盖的买菜车，全靠外挂空气动力学套件和调胎压把风阻系数压到了和跑车齐平：直道上确实能多跑出一大截，省油效果也非常真实，但只要踩下地板油，变速箱换挡那一下停顿还在那里，谁也绕不开。对任何想把单机引擎包一层“SQL 切片 + 对象存储”跑分布式的人来说，这套三层纯 SQL runtime filter 证明了两件事：一是在不动一行 C++ 的前提下，把 833 GiB shuffle 砍掉三分之二完全做得到；二是当你真把它砍平了，接下来决定上限的，就只剩执行器边界本身愿不愿意拆开了。

---

*实验环境说明：全部测试运行于 AWS `us-east-1` 的 16 台 `i8g.2xlarge` Spot 实例（Graviton4，单机 8 vCPU / 64 GiB RAM / 1.875 TB NVMe，集群总计 128 vCPU / 1 TiB RAM），每 worker 限制 8 线程与 52 GiB 内存。数据集为 1 TB TPC-H（SF1000）ZSTD Parquet（770 个文件，共 231.00 GiB），通过同区 VPC S3 Gateway Endpoint 冷读自标准 S3 Standard。`duckdb-scales-zero` 使用未修改的 DuckDB 2.0.1（Snappy 中间文件，AQE 广播阈值 8 MiB），GooseDB 对比数据来自同一硬件规格与同一份 S3 数据集的冷读实测，所有 22 道查询结果均与参考答案逐行精确校验一致。*
