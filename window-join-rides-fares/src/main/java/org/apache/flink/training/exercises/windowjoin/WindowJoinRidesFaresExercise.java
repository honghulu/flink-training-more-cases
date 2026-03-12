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

package org.apache.flink.training.exercises.windowjoin;

import org.apache.flink.api.common.JobExecutionResult;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.PrintSinkFunction;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.flink.training.exercises.common.datatypes.RideAndFare;
import org.apache.flink.training.exercises.common.datatypes.TaxiFare;
import org.apache.flink.training.exercises.common.datatypes.TaxiRide;
import org.apache.flink.training.exercises.common.sources.TaxiFareGenerator;
import org.apache.flink.training.exercises.common.sources.TaxiRideGenerator;
import org.apache.flink.training.exercises.common.utils.MissingSolutionException;

/**
 * The Window Join (Rides and Fares) exercise from the Flink training.
 *
 * <p>The task is to join taxi ride START events with their corresponding fare in the same
 * <b>event-time tumbling window</b> (e.g. 1 hour). Rides and fares are keyed by {@code rideId};
 * within each window, every ride is joined with every fare that has the same {@code rideId}.
 * The result is a stream of {@link RideAndFare}.
 *
 * <p>Use {@link org.apache.flink.streaming.api.datastream.JoinStreams} (or the {@code join()} API),
 * assign event-time timestamps and watermarks to both streams, and use {@link
 * org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows}.
 *
 * <p>This contrasts with the <b>Rides and Fares</b> exercise, which uses {@code connect()} and
 * stateful enrichment instead of a window join.
 */
public class WindowJoinRidesFaresExercise {

    private final SourceFunction<TaxiRide> rideSource;
    private final SourceFunction<TaxiFare> fareSource;
    private final SinkFunction<RideAndFare> sink;

    /** Creates a job using the sources and sink provided. */
    public WindowJoinRidesFaresExercise(
            SourceFunction<TaxiRide> rideSource,
            SourceFunction<TaxiFare> fareSource,
            SinkFunction<RideAndFare> sink) {
        this.rideSource = rideSource;
        this.fareSource = fareSource;
        this.sink = sink;
    }

    /**
     * Main method.
     *
     * @throws Exception which occurs during job execution.
     */
    public static void main(String[] args) throws Exception {
        WindowJoinRidesFaresExercise job =
                new WindowJoinRidesFaresExercise(
                        new TaxiRideGenerator(),
                        new TaxiFareGenerator(),
                        new PrintSinkFunction<>());

        job.execute();
    }

    /**
     * Creates and executes the window join pipeline.
     *
     * @return JobExecutionResult
     * @throws Exception which occurs during job execution.
     */
    public JobExecutionResult execute() throws Exception {

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        DataStream<TaxiRide> rides = env.addSource(rideSource).filter(ride -> ride.isStart);
        DataStream<TaxiFare> fares = env.addSource(fareSource);

        // TODO: assign timestamps and watermarks to both streams,
        // then keyBy(rideId), and join in a tumbling event-time window.
        // Send the result (RideAndFare) to sink.
        throw new MissingSolutionException();
    }
}
