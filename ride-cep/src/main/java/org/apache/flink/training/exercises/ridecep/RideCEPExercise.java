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

package org.apache.flink.training.exercises.ridecep;

import org.apache.flink.api.common.JobExecutionResult;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.PrintSinkFunction;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.flink.training.exercises.common.datatypes.TaxiRide;
import org.apache.flink.training.exercises.common.sources.TaxiRideGenerator;
import org.apache.flink.training.exercises.common.utils.MissingSolutionException;

/**
 * The CEP (Complex Event Processing) exercise.
 *
 * <p>Use Flink CEP to detect <b>completed rides</b>: a START event followed by an END event for the
 * same ride within 2 hours. Key the stream by {@code rideId}, assign event-time timestamps and
 * watermarks, then apply a pattern and output the {@code rideId} of each completed ride.
 *
 * <p>Use {@link org.apache.flink.cep.CEP#pattern}, {@link org.apache.flink.cep.pattern.Pattern}
 * (begin, next, where, within), and process the {@link org.apache.flink.cep.PatternStream}.
 */
public class RideCEPExercise {

    private final SourceFunction<TaxiRide> source;
    private final SinkFunction<Long> sink;

    public RideCEPExercise(SourceFunction<TaxiRide> source, SinkFunction<Long> sink) {
        this.source = source;
        this.sink = sink;
    }

    public static void main(String[] args) throws Exception {
        RideCEPExercise job =
                new RideCEPExercise(new TaxiRideGenerator(), new PrintSinkFunction<>());
        job.execute();
    }

    public JobExecutionResult execute() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        DataStream<TaxiRide> rides = env.addSource(source);
        // TODO: assign timestamps and watermarks, keyBy(rideId),
        // define pattern START then END within 2h, CEP.pattern(...), process and emit rideId, addSink.
        throw new MissingSolutionException();
    }
}
