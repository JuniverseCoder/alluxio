/*
 * The Alluxio Open Foundation licenses this work under the Apache License, version 2.0
 * (the "License"). You may not use this work except in compliance with the License, which is
 * available at www.apache.org/licenses/LICENSE-2.0
 *
 * This software is distributed on an "AS IS" basis, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND,
 * either express or implied, as more fully set forth in the License.
 *
 * See the NOTICE file distributed with this work for information regarding copyright ownership.
 */

package alluxio.network.protocol.databuffer;

import alluxio.conf.Configuration;
import alluxio.conf.PropertyKey;
import alluxio.exception.runtime.ResourceExhaustedRuntimeException;
import alluxio.retry.RetryPolicy;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Direct buffer pool.
 */
public class NioDirectBufferPool {
  private static final Logger LOG = LoggerFactory.getLogger(NioDirectBufferPool.class);
  private static final TreeMap<Integer, LinkedList<ByteBuffer>> BUF_POOL = new TreeMap<>();
  private static final long MEMORY_LIMIT_BYTES;
  // Tracks the total capacity of all buffers managed by this pool (in-use or in-pool)
  private static final AtomicLong TOTAL_ALLOCATED_BYTES = new AtomicLong(0);

  // Tracks buffers that are currently in-use.
  // The key is the System.identityHashCode of the ByteBuffer.
  // The value is a list of info-maps for checked-out buffers with that hash code,
  // this is to handle the rare case of hash code collisions. The list should be thread-safe.
  private static final Map<Integer, List<Map<String, Object>>> CHECKED_OUT_BUFFERS =
      new ConcurrentHashMap<>();


  static {
    MEMORY_LIMIT_BYTES = Configuration.getBytes(
        PropertyKey.WORKER_NIO_DIRECT_BUFFER_POOL_MEMORY_LIMIT);
  }

  /**
   * @param length
   * @return buffer
   */
  public static synchronized ByteBuffer acquire(int length) {
    // 1. Try to acquire from the pool first
    Map.Entry<Integer, LinkedList<ByteBuffer>> entry = BUF_POOL.ceilingEntry(length);
    if (entry != null && !entry.getValue().isEmpty()) {
      // Optimization: if the available buffer is more than double the requested size,
      // it's too wasteful. Allocate a new, perfectly-sized buffer instead.
      if (entry.getKey() <= 2 * length) {
          ByteBuffer buffer = entry.getValue().pop();
          int identityHashCode = System.identityHashCode(buffer);
          LOG.debug("POOL-ACQUIRE buffer [hash:{}] from pool. Requested length: {}. Buffer capacity: {}.",
              identityHashCode, length, buffer.capacity());
          Map<String, Object> checkoutInfo = new HashMap<>();
          checkoutInfo.put("buffer", buffer);
          checkoutInfo.put("threadName", Thread.currentThread().getName());
          checkoutInfo.put("requestedLength", length);
          CHECKED_OUT_BUFFERS.computeIfAbsent(identityHashCode, k -> new LinkedList<>())
              .add(checkoutInfo);
          buffer.clear();
          buffer.limit(length);
          return buffer;
      }
    }

    // 2. No suitable buffer in pool, need to allocate a new one. Log current state.
    long pooledMemory = 0;
    long pooledCount = 0;
    for (Map.Entry<Integer, LinkedList<ByteBuffer>> logEntry : BUF_POOL.entrySet()) {
      pooledCount += logEntry.getValue().size();
      pooledMemory += logEntry.getValue().size() * (long) logEntry.getKey();
    }
    long checkedOutMemory = TOTAL_ALLOCATED_BYTES.get() - pooledMemory;
    long checkedOutCount = CHECKED_OUT_BUFFERS.size();

    // Calculate per-thread-pool stats for checked-out buffers
    Map<String, long[]> threadPoolStats = new HashMap<>(); // [0]=count, [1]=actual_size, [2]=requested_size
    if (checkedOutCount > 0) {
      for (List<Map<String, Object>> infoList : CHECKED_OUT_BUFFERS.values()) {
        for (Map<String, Object> info : infoList) {
          String originalThreadName = (String) info.get("threadName");
          // Group by thread pool name by removing the numeric suffix
          String sanitizedThreadPoolName = originalThreadName.replaceAll("-\\d+$", "");

          ByteBuffer buffer = (ByteBuffer) info.get("buffer");
          long bufferCapacity = buffer.capacity();
          long requestedLength = (int) info.get("requestedLength");

          long[] stats = threadPoolStats.computeIfAbsent(sanitizedThreadPoolName, k -> new long[3]);
          stats[0]++; // count
          stats[1] += bufferCapacity; // actual size
          stats[2] += requestedLength; // requested size
        }
      }
    }
    StringBuilder statsString = new StringBuilder();
    statsString.append(" Checkout Details by Thread Pool: [");
    for (Map.Entry<String, long[]> statEntry : threadPoolStats.entrySet()) {
      statsString.append(String.format("%s: %d buffers (actual: %d B, requested: %d B); ",
          statEntry.getKey(),
          statEntry.getValue()[0], statEntry.getValue()[1], statEntry.getValue()[2]));
    }
    statsString.append("]");

    LOG.info(
        "No suitable buffer in pool. Allocating new buffer of size {}. Requester: {}. "
            + "Pool State: Total Allocated={}B, In Pool={}B ({} buffers), "
            + "Checked Out={}B ({} buffers).{}",
        length, Thread.currentThread().getName(),
        TOTAL_ALLOCATED_BYTES.get(), pooledMemory, pooledCount,
        checkedOutMemory, checkedOutCount, statsString.toString());

    // 3. Check if new allocation would violate the hard limit.
    if (MEMORY_LIMIT_BYTES > 0) {
      if (TOTAL_ALLOCATED_BYTES.get() + length > MEMORY_LIMIT_BYTES) {
        // We are over limit, try to reclaim space from the pool.
        long spaceToReclaim = TOTAL_ALLOCATED_BYTES.get() + length - MEMORY_LIMIT_BYTES;
        long reclaimedBytes = 0;

        Iterator<Map.Entry<Integer, LinkedList<ByteBuffer>>> iter =
            BUF_POOL.entrySet().iterator();
        while (iter.hasNext() && reclaimedBytes < spaceToReclaim) {
          Map.Entry<Integer, LinkedList<ByteBuffer>> poolEntry = iter.next();
          int bufferSize = poolEntry.getKey();
          LinkedList<ByteBuffer> bufferList = poolEntry.getValue();
          while (!bufferList.isEmpty() && reclaimedBytes < spaceToReclaim) {
            bufferList.pop(); // Remove reference to the buffer, making it eligible for GC
            reclaimedBytes += bufferSize;
          }
          if (bufferList.isEmpty()) {
            iter.remove();
          }
        }
        TOTAL_ALLOCATED_BYTES.addAndGet(-reclaimedBytes); // Decrement total allocated count

        // After attempting to reclaim, check again if we have enough space.
        if (TOTAL_ALLOCATED_BYTES.get() + length > MEMORY_LIMIT_BYTES) {
          throw new ResourceExhaustedRuntimeException(String.format(
              "Failed to allocate %d bytes. This would exceed the direct memory pool limit of %d "
                  + "bytes. Attempted to reclaim %d bytes from the pool but it was not enough. "
                  + "Current allocated memory by pool: %d bytes.",
              length, MEMORY_LIMIT_BYTES, reclaimedBytes, TOTAL_ALLOCATED_BYTES.get()), false);
        }
      }
    }

    // 4. Allocate new buffer
    ByteBuffer newBuf = ByteBuffer.allocateDirect(length);
    int identityHashCode = System.identityHashCode(newBuf);
    LOG.debug("POOL-ALLOCATE new buffer [hash:{}] with length {}.", identityHashCode, length);
    TOTAL_ALLOCATED_BYTES.addAndGet(length);
    Map<String, Object> checkoutInfo = new HashMap<>();
    checkoutInfo.put("buffer", newBuf);
    checkoutInfo.put("threadName", Thread.currentThread().getName());
    checkoutInfo.put("requestedLength", length);
    CHECKED_OUT_BUFFERS.computeIfAbsent(identityHashCode, k -> new LinkedList<>())
        .add(checkoutInfo);
    return newBuf;
  }


  /**
   * @param length
   * @param policy the retry policy to use
   * @return buffer
   */
  public static synchronized ByteBuffer acquire(int length, RetryPolicy policy) {
    Error cause = null;
    while (policy.attempt()) {
      try {
        return acquire(length);
      } catch (OutOfMemoryError error) {
        cause = error;
      }
    }
    throw new ResourceExhaustedRuntimeException("Not enough direct memory allocated to buffer",
        cause, false);
  }

  /**
   * @param buffer
   */
  public static synchronized void release(ByteBuffer buffer) {
    int identityHashCode = System.identityHashCode(buffer);
    LOG.debug("POOL-RELEASE attempt for buffer [hash:{}].", identityHashCode);
    List<Map<String, Object>> infoList = CHECKED_OUT_BUFFERS.get(identityHashCode);

    if (infoList != null) {
      Iterator<Map<String, Object>> iterator = infoList.iterator();
      while (iterator.hasNext()) {
        Map<String, Object> info = iterator.next();
        // Use identity comparison (==) to find the exact buffer instance
        if (info.get("buffer") == buffer) {
          iterator.remove();
          LOG.debug("POOL-RELEASE success for buffer [hash:{}].", identityHashCode);
          if (infoList.isEmpty()) {
            CHECKED_OUT_BUFFERS.remove(identityHashCode);
          }
          // The buffer is found and removed, now add it back to the pool
          LinkedList<ByteBuffer> bufList = BUF_POOL.get(buffer.capacity());
          if (bufList == null) {
            bufList = new LinkedList<>();
            BUF_POOL.put(buffer.capacity(), bufList);
          }
          bufList.push(buffer);
          return; // Exit after finding and processing the buffer
        }
      }
    }

    // If we reach here, the buffer was not found
    LOG.warn("POOL-RELEASE failed for buffer [hash:{}]. Not checked out or already released. "
            + "Buffer details: {}", identityHashCode, buffer);
  }
}
