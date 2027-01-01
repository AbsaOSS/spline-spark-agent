/*
 * Copyright 2019 ABSA Group Limited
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

package za.co.absa.spline.test.fixture.spline

import org.apache.spark.ListenerBusAccessor
import org.apache.spark.sql.SparkSession
import za.co.absa.spline.agent.AgentConfig
import za.co.absa.spline.harvester.SparkLineageInitializer._
import za.co.absa.spline.producer.model.{ExecutionEvent, ExecutionPlan}
import za.co.absa.spline.test.fixture.spline.LineageCaptor._

import scala.collection.mutable
import scala.concurrent.duration._
import scala.concurrent.{ExecutionContext, Future}


class LineageCaptor(builderCustomizer: AgentConfig.Builder => AgentConfig.Builder = identity)(implicit session: SparkSession) {

  // The lineages are captured on a Spark listener thread (Spark 3+), and read on the test one.
  private val capturedLineages = mutable.Buffer.empty[CapturedLineage]

  session.enableLineageTracking(
    builderCustomizer(
      AgentConfig.builder()
        .scanClasspath(false)
        .lineageDispatcher(
          new LineageCapturingDispatcher(
            new LineageCaptor.Setter {
              override def capture(plan: ExecutionPlan): Unit = capturedLineages.synchronized {
                capturedLineages += plan -> Nil
              }

              override def capture(event: ExecutionEvent): Unit = capturedLineages.synchronized {
                // the agent sends an event right after the plan it belongs to
                val (plan, events) = capturedLineages.last
                capturedLineages(capturedLineages.length - 1) = plan -> (events :+ event)
              }
            }
          )
        )
    ).build()
  )

  /**
   * Runs the action and returns the first lineage captured from it.
   * The returned future fails if the action produces no lineage.
   *
   * An action can produce several lineages. Use [[lineagesOf]] to get all of them.
   */
  def lineageOf(action: => Unit)(implicit ec: ExecutionContext): Future[CapturedLineage] = {
    lineagesOf(action).map(_.headOption.getOrElse(
      throw new NoSuchElementException("No lineage was captured from the action")
    ))
  }

  /**
   * Runs the action and returns all the lineages captured from it, in the order of capturing.
   * Lineage of anything that was executed before the action is not included.
   */
  def lineagesOf(action: => Unit): Future[Seq[CapturedLineage]] = {
    awaitLineageDelivery()
    capturedLineages.synchronized(capturedLineages.clear())
    action
    awaitLineageDelivery()
    Future.successful(capturedLineages.synchronized(capturedLineages.toList))
  }

  /**
   * Spark 3+ calls the query execution listeners asynchronously, from a listener bus thread,
   * so the lineage can be captured after the action returns. The event that triggers it however
   * is posted to the listener bus before the action returns. Hence, when the bus gets empty,
   * all the lineage of the actions executed so far is captured.
   */
  private def awaitLineageDelivery(): Unit = {
    ListenerBusAccessor.waitUntilEmpty(session.sparkContext, LineageDeliveryTimeout.toMillis)
  }
}

object LineageCaptor {

  private val LineageDeliveryTimeout = 1.minute

  type CapturedLineage = (ExecutionPlan, Seq[ExecutionEvent])

  trait Setter {
    def capture(plan: ExecutionPlan): Unit
    def capture(event: ExecutionEvent): Unit
  }

  trait Getter {
    def lineageOf(action: => Unit): CapturedLineage
  }
}
