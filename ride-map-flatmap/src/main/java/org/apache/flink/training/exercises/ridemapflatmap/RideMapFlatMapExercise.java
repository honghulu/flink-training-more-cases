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

package org.apache.flink.training.exercises.ridemapflatmap;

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
import org.apache.flink.training.exercises.common.utils.MissingSolutionException;

/**
 * The Map / FlatMap exercise.
 *
 * <p>(1) <b>Map</b>: Convert each {@link TaxiRide} to a summary tuple (rideId, driverId,
 * startTimeMillis, startGridCellId). Use {@link org.apache.flink.training.exercises.common.utils.GeoUtils#mapToGridCell}
 * for the start cell.
 *
 * <p>(2) <b>FlatMap</b>: From each ride, emit one record per grid cell along the path (start to
 * end). Use {@link org.apache.flink.training.exercises.common.utils.GeoUtils#mapToGridCellsOnWay}.
 * Output (rideId, cellId) as {@link Tuple2}.
 *
 * <p>From the same source, the map branch goes to one sink and the flatMap branch to another.
 */
public class RideMapFlatMapExercise {

    private final SourceFunction<TaxiRide> source;
    private final SinkFunction<Tuple4<Long, Long, Long, Integer>> mapSink;
    private final SinkFunction<Tuple2<Long, Integer>> flatMapSink;

    public RideMapFlatMapExercise(
            SourceFunction<TaxiRide> source,
            SinkFunction<Tuple4<Long, Long, Long, Integer>> mapSink,
            SinkFunction<Tuple2<Long, Integer>> flatMapSink) {
        this.source = source;
        this.mapSink = mapSink;
        this.flatMapSink = flatMapSink;
    }

    public static void main(String[] args) throws Exception {
        RideMapFlatMapExercise job =
                new RideMapFlatMapExercise(
                        new TaxiRideGenerator(),
                        new PrintSinkFunction<>(),
                        new PrintSinkFunction<>());
        job.execute();
    }

    public JobExecutionResult execute() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        DataStream<TaxiRide> rides = env.addSource(source);
        // TODO: map branch -> mapSink; flatMap branch -> flatMapSink.
        throw new MissingSolutionException();
    }
}
