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

package org.apache.flink.training.solutions.windowjoin;

import org.apache.flink.api.common.JobExecutionResult;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.PrintSinkFunction;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.training.exercises.common.datatypes.RideAndFare;
import org.apache.flink.training.exercises.common.datatypes.TaxiFare;
import org.apache.flink.training.exercises.common.datatypes.TaxiRide;
import org.apache.flink.training.exercises.common.sources.TaxiFareGenerator;
import org.apache.flink.training.exercises.common.sources.TaxiRideGenerator;

import java.time.Duration;

/**
 * Java solution for the Window Join (Rides and Fares) exercise.
 *
 * <p>Joins ride START events with fares in 1-hour event-time tumbling windows by rideId.
 */
public class WindowJoinRidesFaresSolution {

    private final SourceFunction<TaxiRide> rideSource;
    private final SourceFunction<TaxiFare> fareSource;
    private final SinkFunction<RideAndFare> sink;

    public WindowJoinRidesFaresSolution(
            SourceFunction<TaxiRide> rideSource,
            SourceFunction<TaxiFare> fareSource,
            SinkFunction<RideAndFare> sink) {
        this.rideSource = rideSource;
        this.fareSource = fareSource;
        this.sink = sink;
    }

    public static void main(String[] args) throws Exception {
        WindowJoinRidesFaresSolution job =
                new WindowJoinRidesFaresSolution(
                        new TaxiRideGenerator(),
                        new TaxiFareGenerator(),
                        new PrintSinkFunction<>());

        job.execute();
    }

    public JobExecutionResult execute() throws Exception {

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        WatermarkStrategy<TaxiRide> rideWatermarks =
                WatermarkStrategy.<TaxiRide>forBoundedOutOfOrderness(Duration.ofSeconds(60))
                        .withTimestampAssigner((ride, ts) -> ride.getEventTimeMillis());

        WatermarkStrategy<TaxiFare> fareWatermarks =
                WatermarkStrategy.<TaxiFare>forBoundedOutOfOrderness(Duration.ofSeconds(60))
                        .withTimestampAssigner((fare, ts) -> fare.getEventTimeMillis());

        DataStream<TaxiRide> rides =
                env.addSource(rideSource)
                        .filter(ride -> ride.isStart)
                        .assignTimestampsAndWatermarks(rideWatermarks);

        DataStream<TaxiFare> fares =
                env.addSource(fareSource).assignTimestampsAndWatermarks(fareWatermarks);

        DataStream<RideAndFare> joined =
                rides.keyBy(ride -> ride.rideId)
                        .join(fares.keyBy(fare -> fare.rideId))
                        .where(ride -> ride.rideId)
                        .equalTo(fare -> fare.rideId)
                        .window(TumblingEventTimeWindows.of(Time.hours(1)))
                        .apply((TaxiRide ride, TaxiFare fare) -> new RideAndFare(ride, fare));

        joined.addSink(sink);

        return env.execute("Window Join Rides with Fares");
    }
}
