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

# Exercise: CEP (Complex Event Processing)

Use Flink CEP to detect **completed rides**: a START event followed by an END event for the same ride within 2 hours. Key the stream by `rideId`, assign event-time timestamps and watermarks, define the pattern, process matches, and output the `rideId` of each completed ride.

**APIs**: `CEP.pattern`, `Pattern` (begin, next, where, within), `PatternProcessFunction`. This module depends on `flink-cep`.

**Run**: `./gradlew :ride-cep:runJavaExercise` | `runJavaSolution`
