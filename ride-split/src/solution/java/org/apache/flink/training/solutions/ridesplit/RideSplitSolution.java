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

package org.apache.flink.training.solutions.ridesplit;

import org.apache.flink.api.common.JobExecutionResult;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.PrintSinkFunction;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.training.exercises.common.datatypes.TaxiRide;
import org.apache.flink.training.exercises.common.sources.TaxiRideGenerator;
import org.apache.flink.training.exercises.common.utils.GeoUtils;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * Java solution for the Ride Split (Side Output) exercise.
 *
 * <p>Splits the taxi ride stream into: main output = rides in NYC, side output = rides outside NYC.
 */
public class RideSplitSolution {

    private final SourceFunction<TaxiRide> source;
    private final SinkFunction<TaxiRide> mainSink;
    private final SinkFunction<TaxiRide> sideSink;

    public RideSplitSolution(
            SourceFunction<TaxiRide> source,
            SinkFunction<TaxiRide> mainSink,
            SinkFunction<TaxiRide> sideSink) {
        this.source = source;
        this.mainSink = mainSink;
        this.sideSink = sideSink;
    }

    public static void main(String[] args) throws Exception {
        RideSplitSolution job =
                new RideSplitSolution(
                        new TaxiRideGenerator(),
                        new PrintSinkFunction<>(),
                        new PrintSinkFunction<>());

        job.execute();
    }

    public JobExecutionResult execute() throws Exception {

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        SingleOutputStreamOperator<TaxiRide> mainStream =
                env.addSource(source).process(new SplitByNYCFunction());

        mainStream.addSink(mainSink);
        mainStream
                .getSideOutput(SplitByNYCFunction.OUTSIDE_NYC_TAG)
                .addSink(sideSink);

        return env.execute("Ride Split (Side Output)");
    }

    /** Rides in NYC go to main output, others to side output. */
    public static class SplitByNYCFunction extends ProcessFunction<TaxiRide, TaxiRide> {

        public static final OutputTag<TaxiRide> OUTSIDE_NYC_TAG =
                new OutputTag<TaxiRide>("outside-nyc") {};

        @Override
        public void processElement(TaxiRide ride, Context ctx, Collector<TaxiRide> out) {
            boolean inNYC =
                    GeoUtils.isInNYC(ride.startLon, ride.startLat)
                            && GeoUtils.isInNYC(ride.endLon, ride.endLat);
            if (inNYC) {
                out.collect(ride);
            } else {
                ctx.output(OUTSIDE_NYC_TAG, ride);
            }
        }
    }
}
