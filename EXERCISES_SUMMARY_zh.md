<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# Flink 练习题总结（中文）

## 一、现有练习与对应模式（So Far）

| 练习 | 模块名 | 模式类型 | 核心 API / 概念 |
|------|--------|----------|------------------|
| **Ride Cleansing** | ride-cleansing | 无状态过滤 (Filter) | `FilterFunction`、单流、无 key、无状态 |
| **Hourly Tips** | hourly-tips | 键控窗口聚合 (Keyed Window) | `keyBy`、`TumblingEventTimeWindows`、`ProcessWindowFunction`、水印、窗口内 sum + 全局 max |
| **Long Ride Alerts** | long-ride-alerts | 事件时间 + 定时器 + 状态 (Timer & State) | `KeyedProcessFunction`、`ValueState`、`registerEventTimeTimer`、START/END 配对 |
| **Rides and Fares** | rides-and-fares | 双流联结 / 状态扩充 (ConnectedStreams) | `connect`、`RichCoFlatMapFunction`、按 key 缓存一侧流并等待另一侧匹配 |
| **Ride Split** | ride-split | 侧输出 (Side Output) | `OutputTag`、`ProcessFunction`、`Context.output(tag, value)`、`getSideOutput()` |
| **Window Join Rides Fares** | window-join-rides-fares | 窗口联结 (Window Join) | `join()`、`TumblingEventTimeWindows`、`between` 前的双流 keyBy + 水印 |
| **Interval Join Rides Fares** | interval-join-rides-fares | 间隔联结 (Interval Join) | `intervalJoin()`、`between(lower, upper)`、`ProcessJoinFunction` |
| **Session Window Tips** | session-window-tips | 会话窗口 (Session Window) | `EventTimeSessionWindows.withGap()`、按 driverId 会话内聚合小费 |
| **Ride Map FlatMap** | ride-map-flatmap | Map / FlatMap | `map()` 生成摘要、`flatMap()` 按路径网格细胞一对多输出 |
| **Ride CEP** | ride-cep | 复杂事件处理 (CEP) | `CEP.pattern()`、`Pattern`（begin/next/where/within）、`PatternProcessFunction` |

---

## 二、已覆盖的 Flink 常见模式

- **Stateless filter**：单流过滤（Ride Cleansing）
- **Keyed tumbling window**：按 key + 事件时间滚动窗口聚合（Hourly Tips）
- **Event-time + timers + keyed state**：长时告警（Long Rides）
- **Two-stream stateful join (connect)**：按 key 的流式 enrich（Rides and Fares）
- **Side output**：主输出 + 侧输出分流（Ride Split）
- **Window join**：双流在同一时间窗口内按 key 联结（Window Join Rides Fares）
- **Interval join**：双流按 key + 时间区间配对（Interval Join Rides Fares）
- **Session window**：按会话间隙切分的窗口聚合（Session Window Tips）
- **Map / FlatMap**：一对一与一对多转换（Ride Map FlatMap）
- **CEP**：流上模式匹配（Ride CEP）

---

## 三、还有哪些有价值的练习题（未覆盖或可扩展）

以下模式在实际项目中常用，可作为后续扩展方向：

| 方向 | 说明 | 建议练习形式 |
|------|------|----------------|
| **Broadcast State** | 一条流广播到另一条 keyed 流，做配置/规则表驱动处理 | 用「规则流」广播，对「事件流」做动态过滤或打标签 |
| **KeyedBroadcastProcessFunction** | 在广播+keyed 双流场景下访问 keyed state 与 broadcast state | 同上，实现「规则更新 + 每 key 状态」 |
| **Sliding Window** | 滑动窗口（与 Tumbling、Session 并列） | 按 driverId 的 1h 窗口、15min 滑动，求小费总和 |
| **Allowed Lateness + Side Output** | 窗口允许迟到 + 迟到数据侧输出 | 在 Hourly Tips 或 Session 基础上加 `allowedLateness` 与 `OutputTag` |
| **Async I/O** | 在流中异步访问外部存储（如 DB、HTTP） | 用 rideId 异步查「用户画像」再 enrich 到主流 |
| **State TTL** | 为 keyed state 设置 TTL，自动清理 | 在 Rides and Fares 或 Long Rides 中为 state 设置 TTL |
| **Checkpointing / Savepoints** | 配置 checkpoint、从 savepoint 恢复 | 在任意练习上开启 checkpoint、做一次 savepoint 恢复 |
| **Table API / SQL** | 用 Table API 或 SQL 实现与 DataStream 相同的逻辑 | 用 SQL 实现 Hourly Tips 或 Window Join，并与 DataStream 对比 |
| **多流 Union / Connect 组合** | 多于两条流的组合（如 union + connect） | 三条流：rides、fares、promotions，做多路 enrich |
| **更复杂 CEP** | 循环模式、NOT、OR、超时处理 | 如「连续 3 次短途」或「START 后 2h 内无 END」告警 |

---

## 四、小结

- **目前共 10 类练习**：覆盖 Filter、Keyed Tumbling Window、Timer+State、Connect、Side Output、Window Join、Interval Join、Session Window、Map/FlatMap、CEP。
- **建议下一步**：可优先做 **Broadcast State**、**Sliding Window**、**Allowed Lateness + Side Output**、**Async I/O**、**State TTL** 和 **Table API/SQL**，再根据需要补充 Checkpoint/Savepoint 与更复杂 CEP。
