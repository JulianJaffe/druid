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

import org.apache.druid.java.util.common.{FileUtils, ISE, StringUtils}
import org.apache.druid.segment.loading.SegmentCacheManager
import org.apache.druid.spark.registries.SegmentReaderRegistry
import org.apache.druid.spark.utils.ExecutorSegmentCacheManager.{getWorkingDir, loadedSegments}
import org.apache.druid.timeline.DataSegment
import org.apache.hadoop.conf.{Configuration => HConf}

import java.io.File
import java.util.concurrent.{ConcurrentHashMap, ExecutorService}
import java.util.concurrent.atomic.AtomicLong

/**
  * A SegmentCacheManager to handle loading segments for an Executor. Does not support reserving or releasing locations.
  * TODO: This is not particularly thread-safe, which is ok for limited usage on an executor but should be replaced
  *  with actual locks at some point, since the same reason it's ok to not worry about race conditions (any given
  *  executor is only going to load a few segments, and each segment will only be loaded once at the moment) is also
  *  a reason to not worry about the light overhead of actually locking properly
  */
class ExecutorSegmentCacheManager(hadoopConf: HConf) extends SegmentCacheManager with Logging {
  private lazy val taskBytesRead = new AtomicLong(0L)

  /**
    * Checks whether a segment is already cached.
    */
  override def isSegmentCached(segment: DataSegment): Boolean = {
    loadedSegments.containsKey(segment)
  }

  override def getSegmentFiles(segment: DataSegment): File = {
    // TODO: Test this caching works
    val segmentDir = new File(getWorkingDir, segment.getId.toString)
    if (!segmentDir.exists) {
      logInfo(
        StringUtils.format(
          "Fetching segment [%s] to [%s].", segment.getId, segmentDir
        )
      )
      if (!segmentDir.mkdir) throw new ISE("Failed to make directory[%s]", segmentDir)
      val bytesRead = SegmentReaderRegistry.load(segment.getLoadSpec, segmentDir, hadoopConf)
      taskBytesRead.addAndGet(bytesRead)
    }
    loadedSegments.compute(segment, (_, v) => if (Option(v).isEmpty) 1 else v + 1)
    segmentDir
  }

  override def reserve(segment: DataSegment): Boolean = {
    throw new UnsupportedOperationException(ExecutorSegmentCacheManager.unsupportedOperationExceptionMessage)
  }

  override def release(segment: DataSegment): Boolean = {
    throw new UnsupportedOperationException(ExecutorSegmentCacheManager.unsupportedOperationExceptionMessage)
  }

  /**
    * Clean up a segment. If this is the final user of SEGMENT, delete the corresponding working directory as well.
    */
  override def cleanup(segment: DataSegment): Unit = {
    if (isSegmentCached(segment)) {
      val remaining = loadedSegments.compute(segment, (_, v) => if (Option(v).isDefined && v > 1) v - 1 else 0)
      if (remaining == 0) {
        FileUtils.deleteDirectory(new File(getWorkingDir, segment.getId.toString))
      }
      if (loadedSegments.size() == 0) {
        loadedSegments.synchronized {
          FileUtils.deleteDirectory(getWorkingDir)
        }
      }
    } else {
      logWarn(s"Asked to clean segment ${segment.getId.toString} but it wasn't cached!")
    }
  }

  private[spark] def getTaskBytesRead: Long = {
    taskBytesRead.get()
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
    // TODO: I don't think we need to support this operation - spark has a different data lifecycle with different aims
    throw new UnsupportedOperationException("This cache manager does not support pre-loading segments into the page cache")
  }
}

/**
  * A singleton cache manager to handling loading segments on an executor. For now the extra song and dance around
  * tracking the number of times a segment is requested and cleaned is unnecessary since each segment will map to
  * exactly one partition, but this is the first step towards allowing users to specify their desired Spark partitioning
  * separate from how segments are partitioned by Druid in deep storage.
  *
  * Because there isn't an easy way for us to manage the lifecycle of this object since it is shared across tasks on an
  * executor, we make workingDir a var, synchronize writes, and eagerly clean the underlying temp directory, even if
  * this means we may need to recreate it.
  */
object ExecutorSegmentCacheManager{
  private val loadedSegments = new ConcurrentHashMap[DataSegment, Int]()
  private var workingDir: File = _

  private val unsupportedOperationExceptionMessage: String =
    "This cache manager does not support reserving or releasing space independent of fetching a segment."

  private def getWorkingDir: File = {
    loadedSegments.synchronized {
      if (workingDir == null) {
        workingDir = FileUtils.createTempDir
      }
    }
    workingDir
  }
}