/*
 * Copyright 2027 ABSA Group Limited
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.spark

import java.util.concurrent.TimeoutException

/**
 * Gives the test fixtures access to the Spark listener bus, which is `private[spark]`.
 */
object ListenerBusAccessor {

  /**
   * Blocks until every listener has processed all the events that were posted to the listener bus so far.
   *
   * @throws TimeoutException if that does not happen within the given time
   */
  @throws[TimeoutException]
  def waitUntilEmpty(sc: SparkContext, timeoutMillis: Long): Unit = {
    sc.listenerBus.waitUntilEmpty(timeoutMillis)
  }
}
