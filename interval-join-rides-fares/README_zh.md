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

# 练习：间隔联结 (Interval Join) — Rides and Fares

在**时间区间**内将行程流与费用流按 `rideId` 配对，输出 `RideAndFare`。例如：对每个 ride，匹配时间戳在 [rideTime − 2min, rideTime + 2min] 内的 fare。

**核心 API**：`keyBy`、`intervalJoin`、`between(lower, upper)`、`ProcessJoinFunction`、事件时间与水印。

**运行**：`./gradlew :interval-join-rides-fares:runJavaExercise` | `runJavaSolution`
