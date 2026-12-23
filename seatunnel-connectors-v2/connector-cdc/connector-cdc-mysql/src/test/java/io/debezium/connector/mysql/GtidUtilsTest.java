/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.debezium.connector.mysql;

import org.junit.jupiter.api.Test;

import static io.debezium.connector.mysql.GtidUtils.fixRestoredGtidSet;
import static io.debezium.connector.mysql.GtidUtils.mergeGtidSetInto;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Unit test for {@link GtidUtils}. */
class GtidUtilsTest {
    @Test
    void testFixingRestoredGtidSet() {
        GtidSet serverGtidSet = new GtidSet("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-100");
        GtidSet restoredGtidSet = new GtidSet("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:30-100");
        assertEquals(
                "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-100",
                fixRestoredGtidSet(serverGtidSet, restoredGtidSet).toString());

        serverGtidSet = new GtidSet("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-100");
        restoredGtidSet = new GtidSet("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:30-50");
        assertEquals(
                "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-50",
                fixRestoredGtidSet(serverGtidSet, restoredGtidSet).toString());

        serverGtidSet =
                new GtidSet(
                        "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-100:102-200,bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb:20-200");
        restoredGtidSet = new GtidSet("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:106-150");
        assertEquals(
                "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-100:102-150,bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb:20-200",
                fixRestoredGtidSet(serverGtidSet, restoredGtidSet).toString());

        serverGtidSet =
                new GtidSet(
                        "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-100:102-200,bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb:20-200");
        restoredGtidSet =
                new GtidSet(
                        "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:106-150,cccccccc-cccc-cccc-cccc-cccccccccccc:1-100");
        assertEquals(
                "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-100:102-150,bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb:20-200,cccccccc-cccc-cccc-cccc-cccccccccccc:1-100",
                fixRestoredGtidSet(serverGtidSet, restoredGtidSet).toString());

        serverGtidSet =
                new GtidSet(
                        "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-100:102-200,bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb:20-200");
        restoredGtidSet =
                new GtidSet(
                        "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:106-150:152-200,cccccccc-cccc-cccc-cccc-cccccccccccc:1-100");
        assertEquals(
                "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-100:102-200,bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb:20-200,cccccccc-cccc-cccc-cccc-cccccccccccc:1-100",
                fixRestoredGtidSet(serverGtidSet, restoredGtidSet).toString());
    }

    @Test
    void testMergingGtidSets() {
        GtidSet base = new GtidSet("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-100");
        GtidSet toMerge = new GtidSet("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-10");
        assertEquals(
                "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-100",
                mergeGtidSetInto(base, toMerge).toString());

        base = new GtidSet("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-100");
        toMerge = new GtidSet("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb:1-10");
        assertEquals(
                "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-100,bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb:1-10",
                mergeGtidSetInto(base, toMerge).toString());

        base =
                new GtidSet(
                        "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-100,cccccccc-cccc-cccc-cccc-cccccccccccc:1-100");
        toMerge =
                new GtidSet(
                        "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-10,bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb:1-10");
        assertEquals(
                "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-100,bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb:1-10,cccccccc-cccc-cccc-cccc-cccccccccccc:1-100",
                mergeGtidSetInto(base, toMerge).toString());
    }

    @Test
    void testTaggedGtidSetsPreserveIndependentTags() {
        String uuid = "29062d84-fee8-11f1-99d5-f6203192b375";
        GtidSet available = new GtidSet(uuid + ":1-7:stcdc:1-3:maintenance:1-2");
        GtidSet restored = new GtidSet(uuid + ":1-5:stcdc:1-2");

        assertTrue(new GtidSet(uuid + ":stcdc:2").isContainedWithin(available));
        assertFalse(new GtidSet(uuid + ":other:2").isContainedWithin(available));
        assertTrue(available.contains(uuid + ":stcdc:3"));
        assertTrue(available.contains(uuid + ":3"));
        assertFalse(available.contains(uuid + ":other:3"));
        assertEquals(
                uuid + ":1-5:maintenance:1-2:stcdc:1-2",
                GtidUtils.fixRestoredGtidSet(available, restored).toString());
    }

    @Test
    void testMergeTaggedGtidSetsKeepsDistinctTags() {
        String uuid = "29062d84-fee8-11f1-99d5-f6203192b375";
        GtidSet merged =
                GtidUtils.mergeGtidSetInto(
                        new GtidSet(uuid + ":stcdc:1-2"), new GtidSet(uuid + ":maintenance:1-4"));

        assertEquals(uuid + ":maintenance:1-4:stcdc:1-2", merged.toString());
    }

    @Test
    void testTaggedGtidMembershipWithMultipleUuidsAndDisjointIntervals() {
        String firstUuid = "29062d84-fee8-11f1-99d5-f6203192b375";
        String secondUuid = "38f8231c-fee8-11f1-99d5-f6203192b375";
        GtidSet available =
                new GtidSet(
                        firstUuid
                                + ":1-5:maintenance:1-2:stcdc:1-2:4-6,"
                                + secondUuid
                                + ":stcdc:3-4");

        assertTrue(available.contains(firstUuid + ":stcdc:5"));
        assertFalse(available.contains(firstUuid + ":stcdc:3"));
        assertTrue(available.contains(secondUuid + ":stcdc:4"));
        assertTrue(
                new GtidSet(firstUuid + ":stcdc:1-2:4-6," + secondUuid + ":stcdc:3-4")
                        .isContainedWithin(available));
        assertFalse(
                new GtidSet(firstUuid + ":stcdc:1-2:4-7," + secondUuid + ":stcdc:3-4")
                        .isContainedWithin(available));
    }

    @Test
    void testSubtractTaggedGtidSetsPreservesTagIdentity() {
        String uuid = "29062d84-fee8-11f1-99d5-f6203192b375";
        GtidSet available = new GtidSet(uuid + ":stcdc:1-3:maintenance:1-2");
        GtidSet completed = new GtidSet(uuid + ":stcdc:1-2");

        assertEquals(uuid + ":maintenance:1-2:stcdc:3-3", available.subtract(completed).toString());
    }
}
