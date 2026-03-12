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

package org.apache.flink.training.solutions.intervaljoin;

import org.apache.flink.api.common.JobExecutionResult;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.co.ProcessJoinFunction;
import org.apache.flink.streaming.api.functions.sink.PrintSinkFunction;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.training.exercises.common.datatypes.RideAndFare;
import org.apache.flink.training.exercises.common.datatypes.TaxiFare;
import org.apache.flink.training.exercises.common.datatypes.TaxiRide;
import org.apache.flink.training.exercises.common.sources.TaxiFareGenerator;
import org.apache.flink.training.exercises.common.sources.TaxiRideGenerator;
import org.apache.flink.util.Collector;

import java.time.Duration;

/** Solution: join rides with fares in a time interval around the ride's event time. */
public class IntervalJoinRidesFaresSolution {

    private final SourceFunction<TaxiRide> rideSource;
    private final SourceFunction<TaxiFare> fareSource;
    private final SinkFunction<RideAndFare> sink;

    public IntervalJoinRidesFaresSolution(
            SourceFunction<TaxiRide> rideSource,
            SourceFunction<TaxiFare> fareSource,
            SinkFunction<RideAndFare> sink) {
        this.rideSource = rideSource;
        this.fareSource = fareSource;
        this.sink = sink;
    }

    public static void main(String[] args) throws Exception {
        IntervalJoinRidesFaresSolution job =
                new IntervalJoinRidesFaresSolution(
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
                        .intervalJoin(fares.keyBy(fare -> fare.rideId))
                        .between(Time.minutes(-2), Time.minutes(2))
                        .process(
                                new ProcessJoinFunction<TaxiRide, TaxiFare, RideAndFare>() {
                                    @Override
                                    public void processElement(
                                            TaxiRide ride,
                                            TaxiFare fare,
                                            Context ctx,
                                            Collector<RideAndFare> out) {
                                        out.collect(new RideAndFare(ride, fare));
                                    }
                                });

        joined.addSink(sink);
        return env.execute("Interval Join Rides with Fares");
    }
}
