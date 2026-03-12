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

import org.apache.flink.training.exercises.common.datatypes.TaxiFare;
import org.apache.flink.training.exercises.common.datatypes.TaxiRide;

import java.time.Instant;

/** Test data for window join: ride and fare with same rideId and event time in the same hour. */
public class WindowJoinRidesFaresTestBase {

    private static final Instant EPOCH = Instant.EPOCH;

    /** Ride START event with given rideId; event time at EPOCH (same hour window). */
    public static TaxiRide testRide(long rideId) {
        return testRide(rideId, EPOCH);
    }

    /** Ride START event with given rideId and event time. */
    public static TaxiRide testRide(long rideId, Instant eventTime) {
        return new TaxiRide(rideId, true, eventTime, 0F, 0F, 0F, 0F, (short) 1, 0, rideId);
    }

    /** Fare with given rideId; startTime at EPOCH (same hour window as testRide). */
    public static TaxiFare testFare(long rideId) {
        return testFare(rideId, EPOCH);
    }

    /** Fare with given rideId and start time. */
    public static TaxiFare testFare(long rideId, Instant startTime) {
        return new TaxiFare(rideId, 0, rideId, startTime, "", 0F, 0F, 0F);
    }
}
