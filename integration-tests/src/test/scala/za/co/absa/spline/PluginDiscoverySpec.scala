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

package za.co.absa.spline

import org.scalatest.flatspec.AsyncFlatSpec
import org.scalatest.matchers.should.Matchers
import za.co.absa.spline.PluginDiscoverySpec._
import za.co.absa.spline.harvester.plugin.Plugin
import za.co.absa.spline.test.fixture.SparkFixture
import za.co.absa.spline.test.fixture.spline.SplineFixture

import java.util.concurrent.atomic.AtomicInteger

class PluginDiscoverySpec extends AsyncFlatSpec
  with Matchers
  with SparkFixture
  with SplineFixture {

  it should "load an unregistered plugin when the classpath scan is enabled" in
    withNewSparkSession { implicit spark =>
      val countBefore = UnregisteredPlugin.instanceCount.intValue
      withLineageTracking(
        testBody = _ => UnregisteredPlugin.instanceCount.intValue shouldBe countBefore + 1,
        builderCustomizer = _.scanClasspath(true)
      )
    }

  it should "not load an unregistered plugin when the classpath scan is disabled" in
    withNewSparkSession { implicit spark =>
      val countBefore = UnregisteredPlugin.instanceCount.intValue
      withLineageTracking { _ =>
        UnregisteredPlugin.instanceCount.intValue shouldBe countBefore
      }
    }
}

object PluginDiscoverySpec {

  class UnregisteredPlugin extends Plugin {
    UnregisteredPlugin.instanceCount.incrementAndGet()
  }

  object UnregisteredPlugin {
    val instanceCount = new AtomicInteger
  }
}
