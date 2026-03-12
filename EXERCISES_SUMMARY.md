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

# Flink Training Exercises — Summary (English)

## 1. Exercises So Far

| Exercise | Module | Pattern | Core APIs / Concepts |
|----------|--------|---------|----------------------|
| **Ride Cleansing** | ride-cleansing | Stateless filter | `FilterFunction`, single stream, no key, stateless |
| **Hourly Tips** | hourly-tips | Keyed tumbling window | `keyBy`, `TumblingEventTimeWindows`, `ProcessWindowFunction`, watermarks, in-window sum + global max |
| **Long Ride Alerts** | long-ride-alerts | Event-time + timer + state | `KeyedProcessFunction`, `ValueState`, `registerEventTimeTimer`, START/END pairing |
| **Rides and Fares** | rides-and-fares | Two-stream stateful join (connect) | `connect`, `RichCoFlatMapFunction`, buffer one stream by key and match the other |
| **Ride Split** | ride-split | Side output | `OutputTag`, `ProcessFunction`, `Context.output(tag, value)`, `getSideOutput()` |
| **Window Join Rides Fares** | window-join-rides-fares | Window join | `join()`, `TumblingEventTimeWindows`, keyBy + watermarks on both streams |
| **Interval Join Rides Fares** | interval-join-rides-fares | Interval join | `intervalJoin()`, `between(lower, upper)`, `ProcessJoinFunction` |
| **Session Window Tips** | session-window-tips | Session window | `EventTimeSessionWindows.withGap()`, aggregate tips per driver session |
| **Ride Map FlatMap** | ride-map-flatmap | Map / FlatMap | `map()` for summary, `flatMap()` for one-to-many grid cells along path |
| **Ride CEP** | ride-cep | Complex event processing | `CEP.pattern()`, `Pattern` (begin/next/where/within), `PatternProcessFunction` |

---

## 2. Patterns Covered

- **Stateless filter** — Ride Cleansing  
- **Keyed tumbling window** — Hourly Tips  
- **Event-time + timers + keyed state** — Long Rides  
- **Two-stream stateful join (connect)** — Rides and Fares  
- **Side output** — Ride Split  
- **Window join** — Window Join Rides Fares  
- **Interval join** — Interval Join Rides Fares  
- **Session window** — Session Window Tips  
- **Map / FlatMap** — Ride Map FlatMap  
- **CEP** — Ride CEP  

---

## 3. Other Valuable Exercises (Not Yet Covered)

These patterns are common in production and good candidates for more exercises:

| Topic | Description | Idea for an exercise |
|-------|-------------|----------------------|
| **Broadcast State** | One stream broadcast to a keyed stream; use as config/rule table | Broadcast a “rules” stream and use it to filter or tag an “events” stream |
| **KeyedBroadcastProcessFunction** | Process keyed + broadcast streams and access both keyed and broadcast state | Same as above, with per-key state and rule updates |
| **Sliding Window** | Sliding windows (vs tumbling/session) | 1h window, 15min slide, sum tips per driver |
| **Allowed Lateness + Side Output** | Window with allowed lateness and late data to side output | Add `allowedLateness` and `OutputTag` to Hourly Tips or Session Window |
| **Async I/O** | Async lookup to external store (DB, HTTP) from the stream | Enrich rides with “user profile” by async lookup on rideId |
| **State TTL** | Keyed state with TTL and cleanup | Add TTL to state in Rides and Fares or Long Rides |
| **Checkpointing / Savepoints** | Configure checkpointing and recover from savepoint | Enable checkpointing and run a savepoint/restore on any job |
| **Table API / SQL** | Same logic implemented with Table API or SQL | Implement Hourly Tips or Window Join in SQL and compare with DataStream |
| **Multiple streams (union / connect)** | More than two streams combined | Three streams: rides, fares, promotions; multi-way enrich |
| **Advanced CEP** | Looping patterns, NOT, OR, timeout handling | e.g. “3 short rides in a row” or “START with no END within 2h” alert |

---

## 4. Summary

- **10 exercise types** so far: Filter, Keyed Tumbling Window, Timer+State, Connect, Side Output, Window Join, Interval Join, Session Window, Map/FlatMap, CEP.  
- **Next steps**: Consider adding **Broadcast State**, **Sliding Window**, **Allowed Lateness + Side Output**, **Async I/O**, **State TTL**, and **Table API/SQL**, then **Checkpoint/Savepoint** and **advanced CEP** as needed.
