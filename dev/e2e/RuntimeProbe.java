/*
 * Copyright 2026 ABSA Group Limited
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

package za.co.absa.spline.e2e;

public class RuntimeProbe {
    public static void main(String[] args) {
        System.out.println("SPARK=" + org.apache.spark.package$.MODULE$.SPARK_VERSION());
        System.out.println("SCALA=" + scala.util.Properties.versionNumberString());
        System.out.println("HADOOP=" + org.apache.hadoop.util.VersionInfo.getVersion());
        System.out.println("JAVA_VENDOR=" + System.getProperty("java.vendor"));
        System.out.println("JAVA_RUNTIME=" + System.getProperty("java.runtime.version"));
        System.out.println("JAVA_SPEC=" + System.getProperty("java.specification.version"));
        System.out.println("ARCH=" + System.getProperty("os.arch"));
        System.out.println("PROCESSORS=" + Runtime.getRuntime().availableProcessors());
    }
}
