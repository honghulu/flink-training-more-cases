/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.training.solutions.ridemapflatmap;

import org.apache.flink.api.common.JobExecutionResult;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple4;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.PrintSinkFunction;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.flink.training.exercises.common.datatypes.TaxiRide;
import org.apache.flink.training.exercises.common.sources.TaxiRideGenerator;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.training.exercises.common.utils.GeoUtils;
import org.apache.flink.util.Collector;

/** Solution: map rides to (rideId, driverId, startTimeMillis, startGridCell); flatMap to (rideId, cellId) per cell on path. */
public class RideMapFlatMapSolution {

    private final SourceFunction<TaxiRide> source;
    private final SinkFunction<Tuple4<Long, Long, Long, Integer>> mapSink;
    private final SinkFunction<Tuple2<Long, Integer>> flatMapSink;

    public RideMapFlatMapSolution(
            SourceFunction<TaxiRide> source,
            SinkFunction<Tuple4<Long, Long, Long, Integer>> mapSink,
            SinkFunction<Tuple2<Long, Integer>> flatMapSink) {
        this.source = source;
        this.mapSink = mapSink;
        this.flatMapSink = flatMapSink;
    }

    public static void main(String[] args) throws Exception {
        RideMapFlatMapSolution job =
                new RideMapFlatMapSolution(
                        new TaxiRideGenerator(),
                        new PrintSinkFunction<>(),
                        new PrintSinkFunction<>());
        job.execute();
    }

    public JobExecutionResult execute() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        DataStream<TaxiRide> rides = env.addSource(source);

        rides.map(
                        ride ->
                                Tuple4.of(
                                        ride.rideId,
                                        ride.driverId,
                                        ride.getEventTimeMillis(),
                                        GeoUtils.mapToGridCell(ride.startLon, ride.startLat)))
                .addSink(mapSink);

        rides.flatMap(
                        (TaxiRide ride, Collector<Tuple2<Long, Integer>> out) -> {
                            for (Integer cellId :
                                    GeoUtils.mapToGridCellsOnWay(
                                            ride.startLon,
                                            ride.startLat,
                                            ride.endLon,
                                            ride.endLat)) {
                                out.collect(Tuple2.of(ride.rideId, cellId));
                            }
                        })
                .returns(TypeInformation.of(new TypeHint<Tuple2<Long, Integer>>() {}))
                .addSink(flatMapSink);

        return env.execute("Ride Map and FlatMap");
    }
}
