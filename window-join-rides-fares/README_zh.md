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

# 练习：窗口联结 (Window Join) — Rides and Fares

本练习练习 Flink 的 **窗口联结 (Window Join)** 模式：两条流按相同 key 在**同一事件时间窗口**内做配对。

### 任务

将出租车行程流（仅 START 事件）与费用流在 **1 小时事件时间滚动窗口** 内按 `rideId` 联结，输出 `RideAndFare`。

与 **Rides and Fares** 练习对比：该练习使用 `connect` + 状态做流式 enrich；本练习使用 `join()` + 窗口，在同一窗口内配对。

### 核心 API

- `assignTimestampsAndWatermarks`（两条流都要设置事件时间与水印）
- `keyBy(rideId)` 对两条流分别按 rideId 分区
- `stream1.join(stream2).where(...).equalTo(...).window(TumblingEventTimeWindows.of(Time.hours(1))).apply(JoinFunction)`

### 运行

- 练习：`./gradlew :window-join-rides-fares:runJavaExercise`
- 答案：`./gradlew :window-join-rides-fares:runJavaSolution`

### 测试

`./gradlew :window-join-rides-fares:test`
