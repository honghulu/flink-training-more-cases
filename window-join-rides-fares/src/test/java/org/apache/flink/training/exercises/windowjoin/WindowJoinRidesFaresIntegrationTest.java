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
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.flink.test.util.MiniClusterWithClientResource;
import org.apache.flink.training.exercises.common.datatypes.RideAndFare;
import org.apache.flink.training.exercises.common.datatypes.TaxiFare;
import org.apache.flink.training.exercises.common.datatypes.TaxiRide;
import org.apache.flink.training.exercises.common.utils.DataGenerator;
import org.apache.flink.training.exercises.testing.ComposedTwoInputPipeline;
import org.apache.flink.training.exercises.testing.ExecutableTwoInputPipeline;
import org.apache.flink.training.exercises.testing.ParallelTestSource;
import org.apache.flink.training.exercises.testing.TestSink;
import org.apache.flink.training.solutions.windowjoin.WindowJoinRidesFaresSolution;

import org.junit.ClassRule;
import org.junit.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

public class WindowJoinRidesFaresIntegrationTest extends WindowJoinRidesFaresTestBase {

    @ClassRule
    public static MiniClusterWithClientResource flinkCluster =
            new MiniClusterWithClientResource(
                    new MiniClusterResourceConfiguration.Builder()
                            .setNumberSlotsPerTaskManager(2)
                            .setNumberTaskManagers(1)
                            .build());

    /** One ride and one fare in the same 1-hour window; one event later to advance watermark. */
    @Test
    public void testOneRideAndFareInSameWindow() throws Exception {

        Instant t0 = DataGenerator.BEGINNING;
        Instant t2h = t0.plus(Duration.ofHours(2));

        TaxiRide ride1 = testRide(1, t0);
        TaxiFare fare1 = testFare(1, t0);
        TaxiRide ride2 = testRide(2, t2h);

        ParallelTestSource<TaxiRide> rides = new ParallelTestSource<>(ride1, ride2);
        ParallelTestSource<TaxiFare> fares = new ParallelTestSource<>(fare1);
        TestSink<RideAndFare> sink = new TestSink<>();

        JobExecutionResult result = windowJoinPipeline().execute(rides, fares, sink);
        List<RideAndFare> results = sink.getResults(result);

        assertThat(results).hasSize(1);
        assertThat(results.get(0).ride.rideId).isEqualTo(1);
        assertThat(results.get(0).fare.rideId).isEqualTo(1);
    }

    protected ComposedTwoInputPipeline<TaxiRide, TaxiFare, RideAndFare> windowJoinPipeline() {
        ExecutableTwoInputPipeline<TaxiRide, TaxiFare, RideAndFare> exercise =
                (rideSource, fareSource, s) ->
                        new WindowJoinRidesFaresExercise(rideSource, fareSource, s).execute();
        ExecutableTwoInputPipeline<TaxiRide, TaxiFare, RideAndFare> solution =
                (rideSource, fareSource, s) ->
                        new WindowJoinRidesFaresSolution(rideSource, fareSource, s).execute();
        return new ComposedTwoInputPipeline<>(exercise, solution);
    }
}
