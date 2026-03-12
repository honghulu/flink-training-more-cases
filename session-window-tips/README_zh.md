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

# 练习：会话窗口 (Session Window) — Tips

按 **driverId** 对费用流分组，使用**事件时间会话窗口**（例如 30 分钟间隙），计算每个会话内的小费总和，输出 (driverId, sessionEndTimeMillis, totalTips)。

**核心 API**：`EventTimeSessionWindows.withGap()`、水印、`ProcessWindowFunction` 或 `reduce`。

**运行**：`./gradlew :session-window-tips:runJavaExercise` | `runJavaSolution`
