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

package org.apache.flink.training.exercises.sessionwindow;

import org.apache.flink.api.common.JobExecutionResult;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.PrintSinkFunction;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.flink.training.exercises.common.datatypes.TaxiFare;
import org.apache.flink.training.exercises.common.sources.TaxiFareGenerator;
import org.apache.flink.training.exercises.common.utils.MissingSolutionException;

/**
 * The Session Window Tips exercise.
 *
 * <p>Using <b>event-time session windows</b> with a fixed gap (e.g. 30 minutes), key the fare
 * stream by {@code driverId}, and compute the total tips per session. Emit (driverId,
 * sessionEndTimeMillis, totalTips) for each closed session.
 *
 * <p>Use {@link org.apache.flink.streaming.api.windowing.assigners.EventTimeSessionWindows} with
 * {@code withGap(Time.minutes(30))}, assign event-time timestamps and watermarks, then aggregate
 * (e.g. reduce or process).
 */
public class SessionWindowTipsExercise {

    private final SourceFunction<TaxiFare> source;
    private final SinkFunction<Tuple3<Long, Long, Float>> sink;

    public SessionWindowTipsExercise(
            SourceFunction<TaxiFare> source, SinkFunction<Tuple3<Long, Long, Float>> sink) {
        this.source = source;
        this.sink = sink;
    }

    public static void main(String[] args) throws Exception {
        SessionWindowTipsExercise job =
                new SessionWindowTipsExercise(new TaxiFareGenerator(), new PrintSinkFunction<>());
        job.execute();
    }

    public JobExecutionResult execute() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        DataStream<TaxiFare> fares = env.addSource(source);
        // TODO: assign timestamps and watermarks, keyBy(driverId),
        // window(EventTimeSessionWindows.withGap(30 min)), aggregate tips, addSink.
        throw new MissingSolutionException();
    }
}
