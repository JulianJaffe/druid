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

import com.google.common.collect.RangeSet
import org.apache.druid.timeline.partition.{PartitionChunk, ShardSpec, ShardSpecLookup}

import java.util.{List => JList, Map => JMap}
import scala.jdk.CollectionConverters.SeqHasAsJava

/**
  * Dummy Shard Spec used to mark a skipped InputPartition when the underlying segment can be fully pruned during
  * predicate pushdown.
  */
class DummyShardSpec extends ShardSpec {
  override def createChunk[T](obj: T): PartitionChunk[T] = ???

  /**
    * Returns the partition ID of this segment.
    */
  override def getPartitionNum: Int = {
    -1
  }

  override def getNumCorePartitions: Int = {
    0
  }

  override def getLookup(shardSpecs: JList[_ <: ShardSpec]): ShardSpecLookup = null // scalastyle:ignore null

  /**
    * Get dimensions who have possible range for the rows this shard contains.
    *
    * @return list of dimensions who has its possible range. Dimensions with unknown possible range are not listed
    */
  override def getDomainDimensions: JList[String] = List.empty[String].asJava

  /**
    * if given domain ranges are not possible in this shard, return false; otherwise return true;
    *
    * @return possibility of in domain
    */
  override def possibleInDomain(domain: JMap[String, RangeSet[String]]): Boolean = {
    false
  }
}
