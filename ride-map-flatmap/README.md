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

# Exercise: Map / FlatMap

(1) **Map**: Convert each `TaxiRide` to a summary tuple (rideId, driverId, startTimeMillis, startGridCellId) using `GeoUtils.mapToGridCell` for the start cell.  
(2) **FlatMap**: From each ride, emit one record per grid cell along the path using `GeoUtils.mapToGridCellsOnWay`; output (rideId, cellId).

Same source, two branches: map → one sink, flatMap → another sink.

**Run**: `./gradlew :ride-map-flatmap:runJavaExercise` | `runJavaSolution`
