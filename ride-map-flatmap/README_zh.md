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

# 练习：Map / FlatMap

(1) **Map**：将每个 `TaxiRide` 转为摘要元组 (rideId, driverId, startTimeMillis, startGridCellId)，起点网格用 `GeoUtils.mapToGridCell`。  
(2) **FlatMap**：将每个行程按路径上的网格细胞展开，输出多组 (rideId, cellId)，使用 `GeoUtils.mapToGridCellsOnWay`。

同一 source 分出两条流：map 结果写一个 sink，flatMap 结果写另一个 sink。

**运行**：`./gradlew :ride-map-flatmap:runJavaExercise` | `runJavaSolution`
