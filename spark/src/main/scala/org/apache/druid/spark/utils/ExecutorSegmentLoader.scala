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

import org.apache.druid.segment.{IndexIO, QueryableIndexSegment, ReferenceCountingSegment, SegmentLazyLoadFailCallback}
import org.apache.druid.segment.loading.SegmentLoader
import org.apache.druid.timeline.DataSegment
import org.apache.hadoop.conf.{Configuration => HConf}

import java.util.concurrent.ExecutorService

/**
  * A SegmentLoader to manage loading segment files on an executor. For now, a segment loader is created per
  * PartitionReader, which means it will only ever load a single segment. This is slightly wasteful, but avoids needing
  * to manage the SegmentLoader's life cycle outside of a PartitionReader. If the input partition planning logic ever
  * gets smarter than just assigning each segment to a partition, this design decision should be revisited.
  */
class ExecutorSegmentLoader(
                             val hadoopConf: HConf,
                             val indexIO: IndexIO
                           ) extends SegmentLoader with Logging {
  private val cacheManager = new ExecutorSegmentCacheManager(hadoopConf)

  override def getSegment(
                           segment: DataSegment,
                           `lazy`: Boolean,
                           loadFailed: SegmentLazyLoadFailCallback
                         ): ReferenceCountingSegment = {
    val segmentFile = cacheManager.getSegmentFiles(segment)
    val index = indexIO.loadIndex(segmentFile, `lazy`, loadFailed)
    logInfo(s"Loaded segment [${segment.getId}].")
    ReferenceCountingSegment.wrapSegment(new QueryableIndexSegment(index, segment.getId), segment.getShardSpec)
  }

  override def cleanup(segment: DataSegment): Unit = {
    if (cacheManager.isSegmentCached(segment)) {
      cacheManager.cleanup(segment)
    } else {
      logWarn(s"Asked to clean segment ${segment.getId.toString} but it wasn't loaded!")
    }
  }

  /**
    * Asyncly load segment into page cache.
    * Equivalent to `cat segment_files > /dev/null` to force loading the segment index files into page cache so that
    * later when the segment is queried, they are already in page cache and only a minor page fault needs to be triggered
    * instead of a major page fault to make the query latency more consistent.
    *
    * @param segment The segment to load its index files into page cache
    * @param exec    The thread pool to use
    */
  override def loadSegmentIntoPageCache(segment: DataSegment, exec: ExecutorService): Unit = {
    // TODO: I don't believe this is necessary to support, since we only want to read the segment into Spark memory once
    throw new UnsupportedOperationException("This segment loader does not support pre-loading segments into the page cache")
  }
}
