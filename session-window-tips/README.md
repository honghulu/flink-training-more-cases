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

# Exercise: Session Window — Tips

Key the fare stream by **driverId**, use **event-time session windows** (e.g. 30-minute gap), and compute total tips per session. Emit (driverId, sessionEndTimeMillis, totalTips).

**APIs**: `EventTimeSessionWindows.withGap()`, watermarks, `ProcessWindowFunction` or `reduce`.

**Run**: `./gradlew :session-window-tips:runJavaExercise` | `runJavaSolution`
