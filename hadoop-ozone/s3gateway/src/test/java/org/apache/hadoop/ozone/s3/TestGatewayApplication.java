/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hadoop.ozone.s3;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.net.URL;
import java.util.Set;
import java.util.stream.Collectors;
import org.glassfish.jersey.server.ResourceConfig;
import org.junit.jupiter.api.Test;

/**
 * Verifies that {@link GatewayApplication}'s explicit class registration matches
 * Jersey's package-scanning discovery for {@code org.apache.hadoop.ozone.s3}.
 */
class TestGatewayApplication {

  @Test
  void explicitRegistrationsMatchPackageScan() {
    URL mainClassesLocation = GatewayApplication.class.getProtectionDomain().getCodeSource().getLocation();
    ResourceConfig scanned = new ResourceConfig().packages("org.apache.hadoop.ozone.s3");
    Set<Class<?>> expected = scanned.getClasses().stream()
        .filter(c -> c.getName().startsWith("org.apache.hadoop.ozone.s3."))
        .filter(c -> mainClassesLocation.equals(c.getProtectionDomain().getCodeSource().getLocation()))
        .collect(Collectors.toSet());
    Set<Class<?>> actual = new GatewayApplication().getClasses();

    assertEquals(expected, actual);
  }
}
