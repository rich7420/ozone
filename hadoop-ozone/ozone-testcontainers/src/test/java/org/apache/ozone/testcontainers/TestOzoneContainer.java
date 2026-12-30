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

package org.apache.ozone.testcontainers;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.net.URI;
import java.util.Collections;
import org.junit.jupiter.api.Test;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.wait.strategy.HttpWaitStrategy;
import org.testcontainers.utility.DockerImageName;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;

/** Unit and Docker smoke tests for {@link OzoneContainer}. */
class TestOzoneContainer {

  @Test
  void localFactoryConfiguresHttpReadinessWaitCredentialsBucketsAndCors() {
    OzoneContainer ozone = OzoneContainer.local("apache/ozone-local:dev")
        .withCredentials("dev-key", "dev-secret")
        .withRegion("eu-west-1")
        .withBuckets("raw", "warehouse:fso")
        .withCorsOrigins("http://localhost:3000", "https://app.local")
        .withDurability("standard");

    assertTrue(ozone.isLocalMode());
    assertEquals(Collections.singletonList(OzoneContainer.S3G_PORT), ozone.getExposedPorts());
    assertInstanceOf(HttpWaitStrategy.class, ozone.getConfiguredWaitStrategy());
    assertEquals("dev-key", ozone.getAccessKey());
    assertEquals("dev-secret", ozone.getSecretKey());
    assertEquals("eu-west-1", ozone.getRegion());
    assertEquals("dev-key", ozone.getEnvMap().get(OzoneContainer.ENV_ACCESS_KEY));
    assertEquals("dev-secret", ozone.getEnvMap().get(OzoneContainer.ENV_SECRET_KEY));
    assertEquals("eu-west-1", ozone.getEnvMap().get(OzoneContainer.ENV_REGION));
    assertEquals("raw,warehouse:fso", ozone.getEnvMap().get(OzoneContainer.ENV_BUCKETS));
    assertEquals("http://localhost:3000,https://app.local", ozone.getEnvMap().get(OzoneContainer.ENV_CORS_ORIGINS));
    assertEquals("standard", ozone.getEnvMap().get(OzoneContainer.ENV_DURABILITY));
  }

  @Test
  void localFactoryDefaultsToRelaxedDurabilityAndConsistentCredentials() {
    OzoneContainer ozone = OzoneContainer.local(DockerImageName.parse("apache/ozone-local:dev"));

    assertEquals("testuser", ozone.getAccessKey());
    assertEquals("testsecret", ozone.getSecretKey());
    assertEquals("us-east-1", ozone.getRegion());
    assertEquals("testuser", ozone.getEnvMap().get(OzoneContainer.ENV_ACCESS_KEY));
    assertEquals("testsecret", ozone.getEnvMap().get(OzoneContainer.ENV_SECRET_KEY));
    assertEquals("us-east-1", ozone.getEnvMap().get(OzoneContainer.ENV_REGION));
    assertEquals("relaxed", ozone.getEnvMap().get(OzoneContainer.ENV_DURABILITY));
  }

  @Test
  void legacyConstructorPreservesWaitStrategyAndRejectsLocalOnlyHelpers() {
    OzoneContainer legacy = new OzoneContainer(DockerImageName.parse("apache/ozone:2.2.1-all-in-one"));

    assertFalse(legacy.isLocalMode());
    assertInstanceOf(OzoneWaitStrategy.class, legacy.getConfiguredWaitStrategy());
    assertThrows(IllegalStateException.class, () -> legacy.withBuckets("b1"));
    assertThrows(IllegalStateException.class, () -> legacy.withCredentials("a", "b"));
    assertThrows(IllegalStateException.class, () -> legacy.withRegion("us-west-2"));
    assertThrows(IllegalStateException.class, () -> legacy.withCorsOrigins("*"));
    assertThrows(IllegalStateException.class, () -> legacy.withDurability("relaxed"));
    assertThrows(IllegalStateException.class, legacy::getHealthEndpoint);
  }

  @Test
  void putGetThroughS3Gateway() {
    assumeTrue(DockerClientFactory.instance().isDockerAvailable(), "Docker is not available");
    try (OzoneContainer ozone = new OzoneContainer(DockerImageName.parse("apache/ozone:2.2.1-all-in-one"))) {
      // Nothing in the image listens on this port, so it must not hold up readiness.
      ozone.addExposedPort(9999);
      ozone.start();

      try (S3Client s3 = S3Client.builder()
          .endpointOverride(URI.create(ozone.getS3Endpoint()))
          .credentialsProvider(StaticCredentialsProvider.create(
              AwsBasicCredentials.create(ozone.getAccessKey(), ozone.getSecretKey())))
          .region(Region.of(ozone.getRegion()))
          .forcePathStyle(true)
          .overrideConfiguration(c -> c.retryStrategy(b -> b.maxAttempts(1)))
          .build()) {

        String bucket = "test-bucket";
        String key = "hello.txt";
        String body = "hello ozone";

        s3.createBucket(b -> b.bucket(bucket));
        s3.putObject(b -> b.bucket(bucket).key(key), RequestBody.fromString(body));

        assertEquals(body, s3.getObjectAsBytes(b -> b.bucket(bucket).key(key)).asUtf8String());
      }
    }
  }

  /**
   * Opt-in integration test for a locally built headless {@code ozone local} image.
   * Run with {@code -Dozone.testcontainers.local.image=apache/ozone-local:dev} when Docker is available.
   */
  @Test
  void localImageSupportsReadyProbeBucketsS3AndOfs() throws Exception {
    String localImage = System.getProperty("ozone.testcontainers.local.image");
    assumeTrue(!OzoneContainer.isBlank(localImage),
        "Set -Dozone.testcontainers.local.image to test a local Ozone container image");
    assumeTrue(DockerClientFactory.instance().isDockerAvailable(), "Docker is not available");
    try (OzoneContainer ozone = OzoneContainer.local(localImage.trim())
        .withCredentials("ci-user", "ci-secret-123")
        .withRegion("us-west-2")
        .withBuckets("obs-bucket", "fso-bucket:fso")) {
      ozone.start();

      try (S3Client s3 = S3Client.builder()
          .endpointOverride(URI.create(ozone.getS3Endpoint()))
          .credentialsProvider(StaticCredentialsProvider.create(
              AwsBasicCredentials.create(ozone.getAccessKey(), ozone.getSecretKey())))
          .region(Region.of(ozone.getRegion()))
          .forcePathStyle(true)
          .build()) {
        s3.putObject(b -> b.bucket("obs-bucket").key("hello.txt"), RequestBody.fromString("obs-ok"));
        s3.putObject(b -> b.bucket("fso-bucket").key("dir/hello.txt"), RequestBody.fromString("fso-ok"));
        assertEquals("obs-ok", s3.getObjectAsBytes(b -> b.bucket("obs-bucket").key("hello.txt")).asUtf8String());
        assertEquals("fso-ok", s3.getObjectAsBytes(b -> b.bucket("fso-bucket").key("dir/hello.txt")).asUtf8String());
      }
      assertEquals(0, ozone.execInContainer("ozone", "version").getExitCode());
    }
  }
}
