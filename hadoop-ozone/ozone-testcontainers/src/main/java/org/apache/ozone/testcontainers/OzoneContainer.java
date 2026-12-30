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

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import org.apache.hadoop.hdds.annotation.InterfaceStability;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.containers.wait.strategy.WaitStrategy;
import org.testcontainers.utility.DockerImageName;

/**
 * Testcontainers wrapper for a single-node Ozone with S3 Gateway, so JVM integration tests can
 * start Ozone the way they use the MinIO or LocalStack modules.
 *
 * <p>Supports two container modes:
 * <ul>
 *   <li>{@link #local(DockerImageName)}: wraps a headless {@code ozone local} image exposing S3
 *       and single-port readiness ({@code /-/ready}) on port 9878, with fast HTTP readiness waits,
 *       explicit SigV4 credentials, optional bucket provisioning ({@link #withBuckets(String...)}),
 *       and CORS origin configuration ({@link #withCorsOrigins(String...)}).</li>
 *   <li>{@link #OzoneContainer(DockerImageName)}: wraps the legacy all-in-one quickstart image,
 *       waiting via {@code ozone admin safemode wait} until SCM leaves safe mode.</li>
 * </ul>
 */
@InterfaceStability.Evolving
public class OzoneContainer extends GenericContainer<OzoneContainer> {

  public static final int S3G_PORT = 9878;
  public static final String HEALTH_READY_PATH = "/-/ready";

  static final String ENV_ACCESS_KEY = "OZONE_LOCAL_ACCESS_KEY";
  static final String ENV_SECRET_KEY = "OZONE_LOCAL_SECRET_KEY";
  static final String ENV_REGION = "OZONE_LOCAL_REGION";
  static final String ENV_BUCKETS = "OZONE_LOCAL_BUCKETS";
  static final String ENV_CORS_ORIGINS = "OZONE_LOCAL_CORS_ORIGINS";
  static final String ENV_DURABILITY = "OZONE_LOCAL_DURABILITY";

  private static final String DEFAULT_ACCESS_KEY = "testuser";
  private static final String DEFAULT_SECRET_KEY = "testsecret";
  private static final String DEFAULT_REGION = "us-east-1";
  private static final Duration LOCAL_STARTUP_TIMEOUT = Duration.ofSeconds(30);
  private static final Duration LEGACY_STARTUP_TIMEOUT = Duration.ofMinutes(4);

  private final boolean localMode;
  private String accessKey = DEFAULT_ACCESS_KEY;
  private String secretKey = DEFAULT_SECRET_KEY;
  private String region = DEFAULT_REGION;
  private final List<String> buckets = new ArrayList<>();
  private final List<String> corsOrigins = new ArrayList<>();

  /**
   * Creates a container for the legacy all-in-one quickstart image.
   */
  public OzoneContainer(DockerImageName image) {
    this(image, false);
  }

  private OzoneContainer(DockerImageName image, boolean localMode) {
    super(image);
    this.localMode = localMode;
    withExposedPorts(S3G_PORT);
    if (localMode) {
      withEnv(ENV_ACCESS_KEY, accessKey);
      withEnv(ENV_SECRET_KEY, secretKey);
      withEnv(ENV_REGION, region);
      withEnv(ENV_DURABILITY, "relaxed");
      waitingFor(Wait.forHttp(HEALTH_READY_PATH)
          .forPort(S3G_PORT)
          .forStatusCode(200)
          .withStartupTimeout(LOCAL_STARTUP_TIMEOUT));
    } else {
      waitingFor(new OzoneWaitStrategy().withStartupTimeout(LEGACY_STARTUP_TIMEOUT));
    }
  }

  /**
   * Creates a container for a headless {@code ozone local} image exposing S3 and
   * {@value #HEALTH_READY_PATH} on port {@value #S3G_PORT}.
   */
  public static OzoneContainer local(DockerImageName image) {
    return new OzoneContainer(Objects.requireNonNull(image, "image"), true);
  }

  /**
   * Creates a container for a headless {@code ozone local} image name string.
   */
  public static OzoneContainer local(String dockerImageName) {
    return local(DockerImageName.parse(Objects.requireNonNull(dockerImageName, "dockerImageName")));
  }

  /**
   * Configures explicit S3 SigV4 access and secret keys for {@link #local(DockerImageName)} mode.
   */
  public OzoneContainer withCredentials(String newAccessKey, String newSecretKey) {
    requireLocalMode("withCredentials");
    requireNonEmpty(newAccessKey, "accessKey");
    requireNonEmpty(newSecretKey, "secretKey");
    this.accessKey = newAccessKey;
    this.secretKey = newSecretKey;
    withEnv(ENV_ACCESS_KEY, newAccessKey);
    withEnv(ENV_SECRET_KEY, newSecretKey);
    return self();
  }

  /**
   * Configures the S3 signing region for {@link #local(DockerImageName)} mode.
   */
  public OzoneContainer withRegion(String newRegion) {
    requireLocalMode("withRegion");
    requireNonEmpty(newRegion, "region");
    this.region = newRegion;
    withEnv(ENV_REGION, newRegion);
    return self();
  }

  /**
   * Provisions one or more S3 buckets on startup (supports {@code name}, {@code name:obs}, and
   * {@code name:fso} specs) for {@link #local(DockerImageName)} mode.
   */
  public OzoneContainer withBuckets(String... bucketSpecs) {
    requireLocalMode("withBuckets");
    Objects.requireNonNull(bucketSpecs, "bucketSpecs");
    for (String spec : bucketSpecs) {
      requireNonEmpty(spec, "bucketSpec");
      buckets.add(spec.trim());
    }
    if (!buckets.isEmpty()) {
      withEnv(ENV_BUCKETS, String.join(",", buckets));
    }
    return self();
  }

  /**
   * Configures allowed browser CORS origins (e.g. {@code http://localhost:3000} or {@code *}) for
   * {@link #local(DockerImageName)} mode.
   */
  public OzoneContainer withCorsOrigins(String... origins) {
    requireLocalMode("withCorsOrigins");
    Objects.requireNonNull(origins, "origins");
    for (String origin : origins) {
      requireNonEmpty(origin, "origin");
      corsOrigins.add(origin.trim());
    }
    if (!corsOrigins.isEmpty()) {
      withEnv(ENV_CORS_ORIGINS, String.join(",", corsOrigins));
    }
    return self();
  }

  /**
   * Configures the Ratis durability mode ({@code relaxed} or {@code standard}) for
   * {@link #local(DockerImageName)} mode.
   */
  public OzoneContainer withDurability(String durability) {
    requireLocalMode("withDurability");
    requireNonEmpty(durability, "durability");
    withEnv(ENV_DURABILITY, durability.trim());
    return self();
  }

  /** @return S3 Gateway endpoint reachable from the host, e.g. http://localhost:32773 */
  public String getS3Endpoint() {
    return "http://" + getHost() + ":" + getMappedPort(S3G_PORT);
  }

  /** @return single-port readiness endpoint URL for {@link #local(DockerImageName)} containers. */
  public String getHealthEndpoint() {
    requireLocalMode("getHealthEndpoint");
    return getS3Endpoint() + HEALTH_READY_PATH;
  }

  public boolean isLocalMode() {
    return localMode;
  }

  public String getAccessKey() {
    return accessKey;
  }

  public String getSecretKey() {
    return secretKey;
  }

  public String getRegion() {
    return region;
  }

  WaitStrategy getConfiguredWaitStrategy() {
    return getWaitStrategy();
  }

  private void requireLocalMode(String methodName) {
    if (!localMode) {
      throw new IllegalStateException(
          methodName + "() is only supported for containers created via OzoneContainer.local(...).");
    }
  }

  private static void requireNonEmpty(String value, String name) {
    if (isBlank(value)) {
      throw new IllegalArgumentException(name + " must not be null or empty.");
    }
  }

  static boolean isBlank(String value) {
    if (value == null || value.isEmpty()) {
      return true;
    }
    for (int i = 0; i < value.length(); i++) {
      if (!Character.isWhitespace(value.charAt(i))) {
        return false;
      }
    }
    return true;
  }
}
