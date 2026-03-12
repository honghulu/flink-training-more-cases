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

package org.apache.flink.training.exercises.ridesplit;

import org.apache.flink.api.common.JobExecutionResult;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.PrintSinkFunction;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.flink.training.exercises.common.datatypes.TaxiRide;
import org.apache.flink.training.exercises.common.sources.TaxiRideGenerator;
import org.apache.flink.training.exercises.common.utils.MissingSolutionException;

/**
 * The Ride Split exercise from the Flink training.
 *
 * <p>The task of this exercise is to split a stream of taxi ride records into two streams using
 * <b>Side Outputs</b>: (1) main output: rides that both start and end within New York City; (2) side
 * output: all other rides. The main stream should be sent to the main sink, and the side output
 * stream to the side sink.
 *
 * <p>You should use {@link org.apache.flink.util.OutputTag}, {@link
 * org.apache.flink.streaming.api.functions.ProcessFunction}, and {@link
 * SingleOutputStreamOperator#getSideOutput(org.apache.flink.util.OutputTag)}.
 */
public class RideSplitExercise {

    private final SourceFunction<TaxiRide> source;
    private final SinkFunction<TaxiRide> mainSink;
    private final SinkFunction<TaxiRide> sideSink;

    /** Creates a job using the source and sinks provided. */
    public RideSplitExercise(
            SourceFunction<TaxiRide> source,
            SinkFunction<TaxiRide> mainSink,
            SinkFunction<TaxiRide> sideSink) {
        this.source = source;
        this.mainSink = mainSink;
        this.sideSink = sideSink;
    }

    /**
     * Main method.
     *
     * @throws Exception which occurs during job execution.
     */
    public static void main(String[] args) throws Exception {
        RideSplitExercise job =
                new RideSplitExercise(
                        new TaxiRideGenerator(),
                        new PrintSinkFunction<>(),
                        new PrintSinkFunction<>());

        job.execute();
    }

    /**
     * Creates and executes the ride split pipeline (main output + side output).
     *
     * @return JobExecutionResult
     * @throws Exception which occurs during job execution.
     */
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

    /** Splits rides into main output (in NYC) and side output (outside NYC). */
    public static class SplitByNYCFunction
            extends org.apache.flink.streaming.api.functions.ProcessFunction<TaxiRide, TaxiRide> {

        @Override
        public void processElement(TaxiRide ride, Context ctx, org.apache.flink.util.Collector<TaxiRide> out)
                throws Exception {
            throw new MissingSolutionException();
        }

        /** OutputTag for rides that start or end outside NYC. */
        public static final org.apache.flink.util.OutputTag<TaxiRide> OUTSIDE_NYC_TAG =
                new org.apache.flink.util.OutputTag<TaxiRide>("outside-nyc") {};
    }
}
