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

# 练习：侧输出 (Ride Split)

本练习练习 Flink 的 **侧输出 (Side Output)** 模式：将一条流按条件拆成「主输出」和「侧输出」两条流。

### 任务

将 `TaxiRide` 流拆分为两条流：

- **主输出**：起点和终点都在纽约市内的行程
- **侧输出**：其余行程（起点或终点在纽约市外）

主输出写入主 sink，侧输出通过 `OutputTag` 与 `getSideOutput()` 写入侧 sink。

### 核心 API

- `OutputTag`
- `ProcessFunction` 中 `Context.output(OutputTag, value)`
- `SingleOutputStreamOperator.getSideOutput(OutputTag)`

### 运行

- 练习：`./gradlew :ride-split:runJavaExercise`
- 答案：`./gradlew :ride-split:runJavaSolution`

### 测试

`./gradlew :ride-split:test`
