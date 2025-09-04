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

import alluxio.exception.runtime.ResourceExhaustedRuntimeException;
import alluxio.retry.RetryPolicy;

import java.nio.ByteBuffer;
import java.util.LinkedList;
import java.util.Map;
import java.util.TreeMap;

import java.lang.management.BufferPoolMXBean;
import java.lang.management.ManagementFactory;
import java.util.Iterator;
import java.util.List;

/**
 * Direct buffer pool.
 */
public class NioDirectBufferPool {
  private static final TreeMap<Integer, LinkedList<ByteBuffer>> BUF_POOL = new TreeMap<>();
  private static final BufferPoolMXBean DIRECT_BUFFER_POOL_MX_BEAN;
  // Hard memory limit watermark, 90%
  private static final double MEMORY_USAGE_WATERMARK = 0.9;

  static {
    BufferPoolMXBean bean = null;
    try {
      List<BufferPoolMXBean> pools = ManagementFactory.getPlatformMXBeans(BufferPoolMXBean.class);
      for (BufferPoolMXBean b : pools) {
        if ("direct".equals(b.getName())) {
          bean = b;
          break;
        }
      }
    } catch (Exception e) {
      // JMX bean not found, the memory limit logic will be skipped.
    }
    DIRECT_BUFFER_POOL_MX_BEAN = bean;
  }

  /**
   * @param length
   * @return buffer
   */
  public static synchronized ByteBuffer acquire(int length) {
    // 1. Try to acquire from the pool first
    Map.Entry<Integer, LinkedList<ByteBuffer>> entry = BUF_POOL.ceilingEntry(length);
    if (entry != null && !entry.getValue().isEmpty()) {
      ByteBuffer buffer = entry.getValue().pop();
      buffer.clear();
      buffer.limit(length);
      return buffer;
    }

    // 2. Before allocating new memory, check if it would violate the 90% hard limit
    if (DIRECT_BUFFER_POOL_MX_BEAN != null) {
      long totalCapacity = DIRECT_BUFFER_POOL_MX_BEAN.getTotalCapacity();
      if (totalCapacity > 0) {
        long maxAllowedMemory = (long) (totalCapacity * MEMORY_USAGE_WATERMARK);
        long memoryUsed = DIRECT_BUFFER_POOL_MX_BEAN.getMemoryUsed();
        long prospectiveMemoryUsed = memoryUsed + length;

        // 3. If allocation would exceed the limit, we must reclaim space from our own pool first
        if (prospectiveMemoryUsed > maxAllowedMemory) {
          long spaceToReclaim = prospectiveMemoryUsed - maxAllowedMemory;
          long reclaimedBytes = 0;

          // Iterate from the smallest buffers and remove their references
          Iterator<Map.Entry<Integer, LinkedList<ByteBuffer>>> iter =
              BUF_POOL.entrySet().iterator();
          while (iter.hasNext() && reclaimedBytes < spaceToReclaim) {
            Map.Entry<Integer, LinkedList<ByteBuffer>> poolEntry = iter.next();
            int bufferSize = poolEntry.getKey();
            LinkedList<ByteBuffer> bufferList = poolEntry.getValue();
            while (!bufferList.isEmpty() && reclaimedBytes < spaceToReclaim) {
              bufferList.pop(); // Remove reference to the buffer
              reclaimedBytes += bufferSize;
            }
            // If the list becomes empty, remove the entry itself
            if (bufferList.isEmpty()) {
              iter.remove();
            }
          }

          // After removing references, check if we have theoretically freed enough space.
          // If not, fail fast.
          if (reclaimedBytes < spaceToReclaim) {
            throw new ResourceExhaustedRuntimeException(String.format(
                "Failed to allocate %d bytes. This would exceed the 90%% direct memory limit"
                    + " of %d bytes. Attempted to reclaim %d bytes from the pool but it was"
                    + " not enough. Current usage: %d bytes.",
                length, maxAllowedMemory, reclaimedBytes, memoryUsed), false);
          }
        }
      }
    }

    // 4. If we are within limits (or after successful reference removal), allocate the buffer.
    // The calling method acquire(length, policy) will handle retries upon a regular
    // OutOfMemoryError, which can still happen if GC hasn't run yet.
    return ByteBuffer.allocateDirect(length);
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
    LinkedList<ByteBuffer> bufList = BUF_POOL.get(buffer.capacity());
    if (bufList == null) {
      bufList = new LinkedList<>();
      BUF_POOL.put(buffer.capacity(), bufList);
    }
    bufList.push(buffer);
  }
}
