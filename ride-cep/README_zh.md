<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0
-->

# 练习：CEP（复杂事件处理）

用 Flink CEP 检测**已完成行程**：同一 `rideId` 下，先出现 START，再在 2 小时内出现 END。对流按 `rideId` 分区，分配事件时间与水印，定义模式并处理匹配结果，输出已完成行程的 `rideId`。

**核心 API**：`CEP.pattern`、`Pattern`（begin、next、where、within）、`PatternProcessFunction`。本模块依赖 `flink-cep`。

**运行**：`./gradlew :ride-cep:runJavaExercise` | `runJavaSolution`
