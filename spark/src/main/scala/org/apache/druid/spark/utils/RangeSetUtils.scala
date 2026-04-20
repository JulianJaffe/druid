/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.druid.spark.utils

import com.google.common.collect.{BoundType, ImmutableRangeSet, RangeSet, Range => GRange}
import org.apache.druid.java.util.common.{Intervals, JodaUtils}
import org.joda.time.Interval

import scala.jdk.CollectionConverters.{ListHasAsScala, SetHasAsJava, SetHasAsScala}

object RangeSetUtils {
  /**
    * Given two Map[String, RangeSet[T]]s, returns a single merged map from strings to Rangesets. If a key is
    * present in both maps, the two corresponding Rangesets will be intersected when merged.
    *
    * @param left A Map[String, RangeSet[T]] to merge with RIGHT.
    * @param right A Map[String, RangeSet[T]] to merge with LEFT.
    * @return A Map[String, RangeSet[T]] containing all keys in either LEFT or RIGHT. If a key appears in both maps, the
    *         two values are intersected to generate the value in the returned map.
    */
  private[spark] def mergeRangeSetMaps(
                                         left: Map[String, RangeSet[String]],
                                         right: Map[String, RangeSet[String]]
                                       ): Map[String, RangeSet[String]] = {
    // Convert both maps to sequences so they can be concatenated, group by column name, map by extracting the sequence
    // of range sets for the column name across both maps, and reduce by intersectRangeSets
    // Equivalent to (left.toSeq ++ right.toSeq).groupBy(_._1).mapValues(_.map(_._2).reduce(intersectRangeSets))
    (left.toSeq ++ right.toSeq).groupMapReduce(_._1)(_._2)(intersectRangeSets)
  }

  /**
    * Return all ranges common to both LEFT and RIGHT. If ranges in LEFT and RIGHT only partially overlap, returns the
    * overlapping segment(s).
    */
  private[spark] def intersectRangeSets(left: RangeSet[String], right: RangeSet[String]): RangeSet[String] = {
    if (left == null) { // scalastyle:ignore null
      right
    } else if (right == null) { // scalastyle:ignore null
      left
    } else {
      val result = ImmutableRangeSet.copyOf(left)
      // RangeSets aren't fluent and update in place
      result.removeAll(right.complement())
      result
    }
  }

  private[spark] def convertRangeSetToIntervals(rangeSet: RangeSet[String]): Seq[Interval] = {
    val ranges = rangeSet.asRanges().asScala
    val intervals = ranges.map(convertRangeToInterval)
    JodaUtils.condenseIntervals(intervals.asJava).asScala.toSeq
  }

  private[spark] def convertRangeToInterval(range: GRange[String]): Interval = {
    val lowerBound = if (range.hasLowerBound) {
      // TODO: Error handling and support for multiple types (long, int, timestamp, string, etc.)
      range.lowerEndpoint().toLong + (if (range.lowerBoundType() == BoundType.CLOSED) 1 else 0)
    } else {
      JodaUtils.MIN_INSTANT
    }
    val upperBound = if (range.hasUpperBound) {
      // TODO: Error handling and support for multiple types (long, int, timestamp, string, etc.)
      range.upperEndpoint().toLong - (if (range.upperBoundType() == BoundType.CLOSED) 1 else 0)
    } else {
      JodaUtils.MAX_INSTANT
    }
    Intervals.utc(lowerBound, upperBound)
  }
}
