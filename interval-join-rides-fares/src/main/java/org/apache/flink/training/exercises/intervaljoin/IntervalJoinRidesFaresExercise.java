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

package org.apache.flink.training.exercises.intervaljoin;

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
 * The Interval Join (Rides and Fares) exercise.
 *
 * <p>Join taxi ride START events with fares whose timestamp falls within a <b>time interval</b>
 * around the ride's event time (e.g. [rideTime - 2 min, rideTime + 2 min]). Output {@link
 * RideAndFare}.
 *
 * <p>Use {@link org.apache.flink.streaming.api.datastream.KeyedStream#intervalJoin}, {@code
 * between()}, and {@link org.apache.flink.streaming.api.functions.co.ProcessJoinFunction}. Assign
 * event-time timestamps and watermarks to both streams first.
 */
public class IntervalJoinRidesFaresExercise {

    private final SourceFunction<TaxiRide> rideSource;
    private final SourceFunction<TaxiFare> fareSource;
    private final SinkFunction<RideAndFare> sink;

    public IntervalJoinRidesFaresExercise(
            SourceFunction<TaxiRide> rideSource,
            SourceFunction<TaxiFare> fareSource,
            SinkFunction<RideAndFare> sink) {
        this.rideSource = rideSource;
        this.fareSource = fareSource;
        this.sink = sink;
    }

    public static void main(String[] args) throws Exception {
        IntervalJoinRidesFaresExercise job =
                new IntervalJoinRidesFaresExercise(
                        new TaxiRideGenerator(),
                        new TaxiFareGenerator(),
                        new PrintSinkFunction<>());
        job.execute();
    }

    public JobExecutionResult execute() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        DataStream<TaxiRide> rides = env.addSource(rideSource).filter(ride -> ride.isStart);
        DataStream<TaxiFare> fares = env.addSource(fareSource);
        // TODO: assign timestamps and watermarks, then keyBy(rideId),
        // intervalJoin with between(lowerBound, upperBound), process to RideAndFare, addSink.
        throw new MissingSolutionException();
    }
}
