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

import static org.apache.hadoop.hdds.ratis.RatisHelper.newJvmPauseMonitor;
import static org.apache.hadoop.hdds.server.http.HttpServer2.setHttpBaseDir;
import static org.apache.hadoop.ozone.conf.OzoneServiceConfig.DEFAULT_SHUTDOWN_HOOK_PRIORITY;
import static org.apache.hadoop.ozone.s3.S3GatewayConfigKeys.OZONE_S3G_KERBEROS_KEYTAB_FILE_KEY;
import static org.apache.hadoop.ozone.s3.S3GatewayConfigKeys.OZONE_S3G_KERBEROS_PRINCIPAL_KEY;
import static org.apache.hadoop.ozone.s3secret.S3SecretConfigKeys.OZONE_S3G_SECRET_HTTP_ENABLED_KEY;
import static org.apache.hadoop.ozone.s3secret.S3SecretConfigKeys.OZONE_S3G_SECRET_HTTP_ENABLED_KEY_DEFAULT;
import static org.apache.hadoop.ozone.s3sts.S3STSConfigKeys.OZONE_S3G_STS_HTTP_ENABLED_KEY;

import com.google.common.annotations.VisibleForTesting;
import jakarta.annotation.Nullable;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.Objects;
import java.util.concurrent.Callable;
import java.util.function.BooleanSupplier;
import org.apache.hadoop.hdds.cli.GenericCli;
import org.apache.hadoop.hdds.cli.HddsVersionProvider;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.server.http.BaseHttpServer;
import org.apache.hadoop.hdds.tracing.TracingUtil;
import org.apache.hadoop.hdds.utils.HddsServerUtil;
import org.apache.hadoop.hdds.utils.IOUtils;
import org.apache.hadoop.hdds.utils.NettyMetrics;
import org.apache.hadoop.ozone.OzoneSecurityUtil;
import org.apache.hadoop.ozone.om.helpers.OmLCExpiration;
import org.apache.hadoop.ozone.s3.metrics.S3GatewayMetrics;
import org.apache.hadoop.ozone.s3.metrics.S3GatewayVersionMetrics;
import org.apache.hadoop.ozone.s3.signature.LocalS3AuthVerifier;
import org.apache.hadoop.ozone.util.OzoneNetUtils;
import org.apache.hadoop.ozone.util.OzoneVersionInfo;
import org.apache.hadoop.ozone.util.ShutdownHookManager;
import org.apache.hadoop.security.SecurityUtil;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.security.authentication.client.AuthenticationException;
import org.apache.ratis.util.JvmPauseMonitor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.bridge.SLF4JBridgeHandler;
import picocli.CommandLine.Command;

/**
 * This class is used to start/stop S3 compatible rest server.
 */
@Command(name = "ozone s3g",
    hidden = true, description = "S3 compatible rest server.",
    versionProvider = HddsVersionProvider.class,
    mixinStandardHelpOptions = true)
public class Gateway extends GenericCli implements Callable<Void> {

  public static final String LOCAL_BOOTSTRAP_HEADER = LocalS3HealthFilter.LOCAL_BOOTSTRAP_HEADER;

  private static final Logger LOG = LoggerFactory.getLogger(Gateway.class);

  private S3GatewayHttpServer httpServer;
  /** Servlets and static content on separate port. */
  private S3GatewayWebAdminServer contentServer;
  private BaseHttpServer stsServer;
  private S3GatewayMetrics metrics;
  private S3GatewayVersionMetrics versionMetrics;
  private NettyMetrics nettyMetrics;
  private volatile boolean started;
  private volatile boolean localHealthEndpointActive;
  private volatile BooleanSupplier localReadinessCheck;
  private volatile LocalS3HealthFilter localHealthFilter;

  private final JvmPauseMonitor jvmPauseMonitor = newJvmPauseMonitor("S3G");

  public static void main(String[] args) throws Exception {
    redirectJulToSlf4j();
    OzoneNetUtils.disableJvmNetworkAddressCacheIfRequired(
            new OzoneConfiguration());
    new Gateway().run(args);
  }

  @VisibleForTesting
  static void redirectJulToSlf4j() {
    SLF4JBridgeHandler.removeHandlersForRootLogger();
    SLF4JBridgeHandler.install();
  }

  @Override
  public Void call() throws Exception {
    startEmbedded();

    ShutdownHookManager.get().addShutdownHook(() -> {
      try {
        stop();
      } catch (Exception e) {
        LOG.error("Error during stop S3Gateway", e);
      }
    }, DEFAULT_SHUTDOWN_HOOK_PRIORITY);
    return null;
  }

  /**
   * Initializes and starts the S3 Gateway without registering a JVM shutdown hook, for callers
   * that own the gateway lifecycle (such as {@code ozone local}).
   */
  public void startEmbedded() throws Exception {
    startEmbeddedInternal(getOzoneConf(), null, null, null, null, 0L, null);
  }

  /**
   * Initializes and starts the S3 Gateway for {@code ozone local} with an optional in-memory
   * SigV4 verifier attached only to the S3 HTTP server's {@code ServletContext}.
   *
   * <p>Fails closed before opening any listener if the configuration enables Ozone security,
   * non-SIMPLE Hadoop authentication, STS HTTP, or S3 secret HTTP alongside a local verifier.
   */
  public void startEmbeddedForLocal(OzoneConfiguration conf,
      @Nullable LocalS3AuthVerifier localAuthVerifier) throws Exception {
    startEmbeddedForLocal(conf, localAuthVerifier, () -> true, () -> true, null, 0L);
  }

  /**
   * Initializes and starts the S3 Gateway for {@code ozone local} with an optional in-memory
   * SigV4 verifier and single-port headless health/readiness suppliers (supplier-driven gating
   * with no startup-latch hold).
   */
  public void startEmbeddedForLocal(OzoneConfiguration conf,
      @Nullable LocalS3AuthVerifier localAuthVerifier,
      BooleanSupplier localTrafficEnabled,
      BooleanSupplier localReadinessSupplier) throws Exception {
    startEmbeddedForLocal(conf, localAuthVerifier, localTrafficEnabled, localReadinessSupplier, null, 0L);
  }

  /**
   * Initializes and starts the S3 Gateway for {@code ozone local} with an optional in-memory
   * SigV4 verifier, single-port headless health/readiness suppliers, and an internal bootstrap
   * token header used during bucket provisioning before external traffic is released.
   */
  public void startEmbeddedForLocal(OzoneConfiguration conf,
      @Nullable LocalS3AuthVerifier localAuthVerifier,
      BooleanSupplier localTrafficEnabled,
      BooleanSupplier localReadinessSupplier,
      @Nullable String localBootstrapToken) throws Exception {
    startEmbeddedForLocal(conf, localAuthVerifier, localTrafficEnabled, localReadinessSupplier,
        localBootstrapToken, LocalS3HealthFilter.DEFAULT_STARTUP_HOLD_MILLIS);
  }

  /**
   * Initializes and starts the S3 Gateway for {@code ozone local} with a caller-specified
   * bounded startup-gate hold duration so early clients wait until startup finishes.
   */
  public void startEmbeddedForLocal(OzoneConfiguration conf,
      @Nullable LocalS3AuthVerifier localAuthVerifier,
      BooleanSupplier localTrafficEnabled,
      BooleanSupplier localReadinessSupplier,
      @Nullable String localBootstrapToken,
      long startupHoldMillis) throws Exception {
    startEmbeddedForLocal(conf, localAuthVerifier, localTrafficEnabled, localReadinessSupplier,
        localBootstrapToken, startupHoldMillis, null);
  }

  /**
   * Initializes and starts the S3 Gateway for {@code ozone local} with an optional local browser
   * CORS policy installed after the local health/startup-gate filter and before Jersey auth.
   */
  public void startEmbeddedForLocal(OzoneConfiguration conf,
      @Nullable LocalS3AuthVerifier localAuthVerifier,
      BooleanSupplier localTrafficEnabled,
      BooleanSupplier localReadinessSupplier,
      @Nullable String localBootstrapToken,
      long startupHoldMillis,
      @Nullable LocalS3CorsPolicy localCorsPolicy) throws Exception {
    Objects.requireNonNull(conf, "conf");
    Objects.requireNonNull(localTrafficEnabled, "localTrafficEnabled");
    Objects.requireNonNull(localReadinessSupplier, "localReadinessSupplier");
    validateLocalAuthConfiguration(conf, localAuthVerifier);
    OzoneConfigurationHolder.resetConfiguration();
    startEmbeddedInternal(new OzoneConfiguration(conf), localAuthVerifier, localTrafficEnabled,
        localReadinessSupplier, localBootstrapToken, startupHoldMillis, localCorsPolicy);
  }

  /**
   * Releases the local startup gate so external S3 requests waiting during parallel startup either
   * proceed immediately ({@code succeeded=true}) or receive {@code 503 ServiceUnavailable}.
   */
  public void releaseLocalStartupGate(boolean succeeded) {
    LocalS3HealthFilter filter = localHealthFilter;
    if (filter != null) {
      filter.releaseStartupGate(succeeded);
    }
  }

  public static void validateLocalAuthConfiguration(OzoneConfiguration conf,
      @Nullable LocalS3AuthVerifier localAuthVerifier) {
    if (localAuthVerifier == null) {
      return;
    }
    if (OzoneSecurityUtil.isSecurityEnabled(conf)) {
      throw new IllegalStateException(
          "Local S3 SigV4 verifier cannot be used when ozone.security.enabled is true.");
    }
    if (SecurityUtil.getAuthenticationMethod(conf) != UserGroupInformation.AuthenticationMethod.SIMPLE) {
      throw new IllegalStateException(
          "Local S3 SigV4 verifier requires SIMPLE Hadoop authentication, but found "
              + SecurityUtil.getAuthenticationMethod(conf) + ".");
    }
    if (conf.getBoolean(OZONE_S3G_STS_HTTP_ENABLED_KEY, false)) {
      throw new IllegalStateException(
          "Local S3 SigV4 verifier cannot be combined with " + OZONE_S3G_STS_HTTP_ENABLED_KEY + "=true.");
    }
    if (conf.getBoolean(OZONE_S3G_SECRET_HTTP_ENABLED_KEY, OZONE_S3G_SECRET_HTTP_ENABLED_KEY_DEFAULT)) {
      throw new IllegalStateException(
          "Local S3 SigV4 verifier cannot be combined with " + OZONE_S3G_SECRET_HTTP_ENABLED_KEY + "=true.");
    }
  }

  private void startEmbeddedInternal(OzoneConfiguration ozoneConfiguration,
      @Nullable LocalS3AuthVerifier localAuthVerifier,
      @Nullable BooleanSupplier localTrafficEnabled,
      @Nullable BooleanSupplier localReadinessSupplier,
      @Nullable String localBootstrapToken,
      long startupHoldMillis,
      @Nullable LocalS3CorsPolicy localCorsPolicy) throws Exception {
    OzoneConfigurationHolder.setConfiguration(ozoneConfiguration);
    TracingUtil.installMdcContextStorage();
    TracingUtil.initTracing("S3gateway", OzoneConfigurationHolder.configuration());
    UserGroupInformation.setConfiguration(OzoneConfigurationHolder.configuration());
    loginS3GUser(OzoneConfigurationHolder.configuration());
    setHttpBaseDir(OzoneConfigurationHolder.configuration());
    setLifecycleTestMode(OzoneConfigurationHolder.configuration());
    LocalS3HealthFilter healthFilter = null;
    if (localReadinessSupplier != null) {
      localHealthEndpointActive = true;
      localReadinessCheck = localReadinessSupplier;
      BooleanSupplier trafficGate = localTrafficEnabled != null ? localTrafficEnabled : () -> true;
      healthFilter = new LocalS3HealthFilter(
          OzoneConfigurationHolder.configuration(), trafficGate, this::isReady,
          localBootstrapToken, startupHoldMillis);
    } else {
      localHealthEndpointActive = false;
      localReadinessCheck = null;
    }
    localHealthFilter = healthFilter;
    LocalS3CorsFilter corsFilter = localCorsPolicy != null ? new LocalS3CorsFilter(localCorsPolicy) : null;
    httpServer = new S3GatewayHttpServer(
        OzoneConfigurationHolder.configuration(), "s3gateway", localAuthVerifier, healthFilter, corsFilter);
    contentServer = new S3GatewayWebAdminServer(OzoneConfigurationHolder.configuration(), "s3g-web");
    stsServer = new S3STSHttpServer(OzoneConfigurationHolder.configuration(), "s3g-sts");
    metrics = S3GatewayMetrics.create(OzoneConfigurationHolder.configuration());
    versionMetrics = S3GatewayVersionMetrics.create();
    nettyMetrics = NettyMetrics.create();
    start();
  }

  public void start() throws IOException {
    String[] originalArgs = getCmd().getParseResult() != null
        ? getCmd().getParseResult().originalArgs().toArray(new String[0])
        : new String[0];
    HddsServerUtil.startupShutdownMessage(OzoneVersionInfo.OZONE_VERSION_INFO,
        Gateway.class, originalArgs, LOG, OzoneConfigurationHolder.configuration());

    LOG.info("Starting Ozone S3 gateway");
    HddsServerUtil.initializeMetrics(OzoneConfigurationHolder.configuration(), "S3Gateway");
    jvmPauseMonitor.start();
    httpServer.start();
    contentServer.start();
    stsServer.start();
    started = true;
  }

  public void stop() throws Exception {
    LOG.info("Stopping Ozone S3 gateway");
    started = false;
    releaseLocalStartupGate(false);
    IOUtils.closeQuietly(httpServer, contentServer, stsServer);
    jvmPauseMonitor.stop();
    S3GatewayMetrics.unRegister();
    if (versionMetrics != null) {
      versionMetrics.unRegister();
    }
    if (nettyMetrics != null) {
      nettyMetrics.unregister();
    }
  }

  /**
   * Lifecycle configuration is validated in S3 Gateway before it is sent to OM, so the test mode set on OM
   * must also be applied here.
   */
  @VisibleForTesting
  static void setLifecycleTestMode(OzoneConfiguration conf) {
    boolean testEnabled = conf.getBoolean(OmLCExpiration.TEST_ENABLED_KEY, false);
    if (testEnabled) {
      LOG.warn("{} is enabled, lifecycle expiration validation is relaxed. This is for testing only " +
          "and must not be enabled in production.", OmLCExpiration.TEST_ENABLED_KEY);
    }
    OmLCExpiration.setTest(testEnabled);
  }

  private static void loginS3GUser(OzoneConfiguration conf)
      throws IOException, AuthenticationException {
    if (OzoneSecurityUtil.isSecurityEnabled(conf)) {
      if (SecurityUtil.getAuthenticationMethod(conf).equals(
          UserGroupInformation.AuthenticationMethod.KERBEROS)) {
        if (LOG.isDebugEnabled()) {
          LOG.debug("Ozone security is enabled. Attempting login for S3G user. "
                  + "Principal: {}, keytab: {}",
              conf.get(OZONE_S3G_KERBEROS_PRINCIPAL_KEY),
              conf.get(OZONE_S3G_KERBEROS_KEYTAB_FILE_KEY));
        }

        SecurityUtil.login(conf, OZONE_S3G_KERBEROS_KEYTAB_FILE_KEY,
            OZONE_S3G_KERBEROS_PRINCIPAL_KEY);
      } else {
        throw new AuthenticationException(SecurityUtil.getAuthenticationMethod(
            conf) + " authentication method not supported. S3G user login "
            + "failed.");
      }
      LOG.info("S3Gateway login successful.");
    }
  }

  public InetSocketAddress getHttpAddress() {
    return this.httpServer != null ? this.httpServer.getHttpAddress() : null;
  }

  @VisibleForTesting
  public InetSocketAddress getHttpsAddress() {
    return this.httpServer != null ? this.httpServer.getHttpsAddress() : null;
  }

  public InetSocketAddress getWebAdminHttpAddress() {
    return this.contentServer != null ? this.contentServer.getHttpAddress() : null;
  }

  public boolean isLocalHealthEndpointActive() {
    return localHealthEndpointActive;
  }

  public boolean isHealthCheckEnabled() {
    return localHealthEndpointActive || (this.contentServer != null && this.contentServer.isHealthCheckEnabled());
  }

  public boolean isWebAdminReady() {
    return this.contentServer == null || !this.contentServer.isHealthCheckEnabled() || this.contentServer.isReady();
  }

  public boolean isReady() {
    if (!started || !isWebAdminReady()) {
      return false;
    }
    BooleanSupplier localCheck = localReadinessCheck;
    return localCheck == null || localCheck.getAsBoolean();
  }

}
