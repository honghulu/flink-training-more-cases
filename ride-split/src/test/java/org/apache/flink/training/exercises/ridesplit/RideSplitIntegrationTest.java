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
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.flink.test.util.MiniClusterWithClientResource;
import org.apache.flink.training.exercises.common.datatypes.TaxiRide;
import org.apache.flink.training.exercises.common.utils.MissingSolutionException;
import org.apache.flink.training.exercises.testing.ParallelTestSource;
import org.apache.flink.training.exercises.testing.TestSink;
import org.apache.flink.training.solutions.ridesplit.RideSplitSolution;

import org.junit.ClassRule;
import org.junit.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

public class RideSplitIntegrationTest extends RideSplitTestBase {

    @ClassRule
    public static MiniClusterWithClientResource flinkCluster =
            new MiniClusterWithClientResource(
                    new MiniClusterResourceConfiguration.Builder()
                            .setNumberSlotsPerTaskManager(2)
                            .setNumberTaskManagers(1)
                            .build());

    @Test
    public void testMainOutputContainsOnlyNYCRides() throws Exception {

        TaxiRide inNYC = testRide(-73.9947F, 40.750626F, -73.9947F, 40.750626F);
        TaxiRide outsideNYC = testRide(0, 90, 0, 90);

        ParallelTestSource<TaxiRide> source = new ParallelTestSource<>(inNYC, outsideNYC);
        TestSink<TaxiRide> mainSink = new TestSink<>("main");
        TestSink<TaxiRide> sideSink = new TestSink<>("side");

        JobExecutionResult result = runPipeline(source, mainSink, sideSink);

        assertThat(mainSink.getResults(result)).containsExactly(inNYC);
        assertThat(sideSink.getResults(result)).containsExactly(outsideNYC);
    }

    @Test
    public void testSideOutputContainsNonNYCRides() throws Exception {

        TaxiRide fromPole = testRide(0, 90, -73.9947F, 40.750626F);
        TaxiRide toPole = testRide(-73.9947F, 40.750626F, 0, 90);

        ParallelTestSource<TaxiRide> source = new ParallelTestSource<>(fromPole, toPole);
        TestSink<TaxiRide> mainSink = new TestSink<>("main");
        TestSink<TaxiRide> sideSink = new TestSink<>("side");

        JobExecutionResult result = runPipeline(source, mainSink, sideSink);

        assertThat(mainSink.getResults(result)).isEmpty();
        assertThat(sideSink.getResults(result)).containsExactlyInAnyOrder(fromPole, toPole);
    }

    protected JobExecutionResult runPipeline(
            SourceFunction<TaxiRide> source,
            TestSink<TaxiRide> mainSink,
            TestSink<TaxiRide> sideSink)
            throws Exception {
        try {
            return new RideSplitExercise(source, mainSink, sideSink).execute();
        } catch (Exception e) {
            if (MissingSolutionException.ultimateCauseIsMissingSolution(e)) {
                return new RideSplitSolution(source, mainSink, sideSink).execute();
            }
            throw e;
        }
    }
}
