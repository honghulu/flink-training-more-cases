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

package org.apache.flink.training.solutions.ridecep;

import org.apache.flink.api.common.JobExecutionResult;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.cep.CEP;
import org.apache.flink.cep.PatternProcessFunction;
import org.apache.flink.cep.pattern.Pattern;
import org.apache.flink.cep.pattern.conditions.SimpleCondition;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.PrintSinkFunction;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.training.exercises.common.datatypes.TaxiRide;
import org.apache.flink.training.exercises.common.sources.TaxiRideGenerator;
import org.apache.flink.util.Collector;

import java.time.Duration;
import java.util.List;
import java.util.Map;

/** Solution: CEP pattern START then END within 2h, output rideId. */
public class RideCEPSolution {

    private final SourceFunction<TaxiRide> source;
    private final SinkFunction<Long> sink;

    public RideCEPSolution(SourceFunction<TaxiRide> source, SinkFunction<Long> sink) {
        this.source = source;
        this.sink = sink;
    }

    public static void main(String[] args) throws Exception {
        RideCEPSolution job =
                new RideCEPSolution(new TaxiRideGenerator(), new PrintSinkFunction<>());
        job.execute();
    }

    public JobExecutionResult execute() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        WatermarkStrategy<TaxiRide> watermarkStrategy =
                WatermarkStrategy.<TaxiRide>forBoundedOutOfOrderness(Duration.ofSeconds(60))
                        .withTimestampAssigner((ride, ts) -> ride.getEventTimeMillis());

        DataStream<TaxiRide> rides =
                env.addSource(source).assignTimestampsAndWatermarks(watermarkStrategy);

        Pattern<TaxiRide, ?> pattern =
                Pattern.<TaxiRide>begin("start")
                        .where(SimpleCondition.of(ride -> ride.isStart))
                        .next("end")
                        .where(SimpleCondition.of(ride -> !ride.isStart))
                        .within(Time.hours(2));

        DataStream<Long> completedRides =
                CEP.pattern(rides.keyBy(ride -> ride.rideId), pattern)
                        .process(
                                new PatternProcessFunction<TaxiRide, Long>() {
                                    @Override
                                    public void processMatch(
                                            Map<String, List<TaxiRide>> match,
                                            Context ctx,
                                            Collector<Long> out) {
                                        TaxiRide start = match.get("start").get(0);
                                        out.collect(start.rideId);
                                    }
                                });

        completedRides.addSink(sink);
        return env.execute("Ride CEP - Completed Rides");
    }
}
