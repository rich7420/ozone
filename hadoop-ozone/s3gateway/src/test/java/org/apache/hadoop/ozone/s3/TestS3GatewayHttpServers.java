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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.hadoop.ozone.om.helpers.S3STSUtils.OZONE_S3G_STS_TEST_MIN_DURATION_SECONDS_KEY;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.Socket;
import java.net.URI;
import java.nio.file.Path;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.enterprise.inject.spi.BeanManager;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.CommonConfigurationKeysPublic;
import org.apache.hadoop.hdds.conf.MutableConfigurationSource;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.metrics2.lib.DefaultMetricsSystem;
import org.apache.hadoop.ozone.OzoneConfigKeys;
import org.apache.hadoop.ozone.s3secret.S3SecretConfigKeys;
import org.apache.hadoop.ozone.s3sts.S3STSConfigKeys;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.security.authentication.server.KerberosAuthenticationHandler;
import org.apache.ozone.test.GenericTestUtils.PortAllocator;
import org.eclipse.jetty.ee8.servlet.FilterHolder;
import org.eclipse.jetty.ee8.webapp.WebAppContext;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;

/**
 * Tests the CDI wiring of the S3 Gateway HTTP servers.
 */
@Execution(ExecutionMode.SAME_THREAD)
class TestS3GatewayHttpServers {

  /**
   * Attribute Weld's JettyContainer probes for, set by CdiDecoratingListener.
   */
  private static final String CDI_ATTRIBUTE = "org.eclipse.jetty.cdi";
  private static final String CDI_MODE = "CdiDecoratingListener";

  @TempDir
  private Path tempDir;

  /**
   * Switching {@link UserGroupInformation} to Kerberos reads the default
   * realm, which the JDK resolves from these properties when there is no
   * krb5.conf, as in CI.
   */
  private static String previousKerberosRealm;
  private static String previousKerberosKdc;
  private static boolean previousMetricsMiniClusterMode;

  @BeforeAll
  static void fakeKerberosRealm() {
    previousKerberosRealm = System.getProperty("java.security.krb5.realm");
    previousKerberosKdc = System.getProperty("java.security.krb5.kdc");
    previousMetricsMiniClusterMode = DefaultMetricsSystem.inMiniClusterMode();
    DefaultMetricsSystem.setMiniClusterMode(true);
    System.setProperty("java.security.krb5.realm", "EXAMPLE.COM");
    System.setProperty("java.security.krb5.kdc", "localhost");
  }

  @AfterAll
  static void clearKerberosRealm() {
    DefaultMetricsSystem.shutdown();
    DefaultMetricsSystem.setMiniClusterMode(previousMetricsMiniClusterMode);
    if (previousKerberosRealm == null) {
      System.clearProperty("java.security.krb5.realm");
    } else {
      System.setProperty("java.security.krb5.realm", previousKerberosRealm);
    }
    if (previousKerberosKdc == null) {
      System.clearProperty("java.security.krb5.kdc");
    } else {
      System.setProperty("java.security.krb5.kdc", previousKerberosKdc);
    }
  }

  /**
   * An enabled server gets Jetty's CDI integration attribute, without which
   * Weld falls through to its legacy Jetty container and fails to start the
   * context on Jetty 12.
   */
  @Test
  void enabledServerInstallsCdiIntegrationAttribute() throws Exception {
    OzoneConfiguration conf = newConf();
    conf.set(S3GatewayConfigKeys.OZONE_S3G_HTTP_ADDRESS_KEY,
        PortAllocator.localhostWithFreePort());

    ExposedS3GatewayHttpServer server = new ExposedS3GatewayHttpServer(conf);

    assertEquals(CDI_MODE, server.context().getAttribute(CDI_ATTRIBUTE));
  }

  /**
   * A disabled server never builds its HTTP server, so it has no web app
   * context: installing the CDI listener must be skipped rather than fail. The
   * STS server is disabled by default, so the S3 Gateway would not start at all.
   */
  @Test
  void disabledStsServerIsCreatedWithoutCdiIntegration() {
    OzoneConfiguration conf = newConf();
    assertFalse(conf.getBoolean(S3STSConfigKeys.OZONE_S3G_STS_HTTP_ENABLED_KEY,
        OzoneConfigKeys.OZONE_S3G_STS_HTTP_ENABLED_DEFAULT),
        "the STS server is expected to be disabled by default");

    assertDoesNotThrow(() -> new S3STSHttpServer(conf, "s3g-sts"));
  }

  @Test
  void disabledWebAdminServerIsCreatedWithoutFailure() throws Exception {
    OzoneConfiguration conf = newConf();
    conf.setBoolean(S3GatewayConfigKeys.OZONE_S3G_WEBADMIN_HTTP_ENABLED_KEY, false);

    try (S3GatewayWebAdminServer server = new S3GatewayWebAdminServer(conf, "s3g-web")) {
      server.start();
      assertNull(server.getHttpAddress());
      assertFalse(server.isHealthCheckEnabled());
    }
  }

  @Test
  void disabledStsServerIgnoresInvalidMinDurationConfig() {
    final OzoneConfiguration conf = newConf();
    conf.setInt(OZONE_S3G_STS_TEST_MIN_DURATION_SECONDS_KEY, 0);

    assertDoesNotThrow(
        () -> {
          try (S3STSHttpServer server = new S3STSHttpServer(conf, "s3g-sts")) {
            assertNull(server.getHttpAddress());
          }
        });
  }

  @Test
  void enabledStsServerRejectsInvalidMinDurationConfig() {
    final OzoneConfiguration conf = newConf();
    conf.setBoolean(S3STSConfigKeys.OZONE_S3G_STS_HTTP_ENABLED_KEY, true);
    conf.set(S3STSConfigKeys.OZONE_S3G_STS_HTTP_ADDRESS_KEY, PortAllocator.localhostWithFreePort());
    conf.setInt(OZONE_S3G_STS_TEST_MIN_DURATION_SECONDS_KEY, 0);

    assertThrows(
        IllegalArgumentException.class, () -> {
          try (S3STSHttpServer ignored = new S3STSHttpServer(conf, "s3g-sts")) {
            fail("Expected invalid minimum duration configuration to be rejected");
          }
        });
  }

  @Test
  void enabledStsServerAcceptsValidMinDurationConfig() {
    final OzoneConfiguration conf = newConf();
    conf.setBoolean(S3STSConfigKeys.OZONE_S3G_STS_HTTP_ENABLED_KEY, true);
    conf.set(S3STSConfigKeys.OZONE_S3G_STS_HTTP_ADDRESS_KEY, PortAllocator.localhostWithFreePort());
    conf.setInt(OZONE_S3G_STS_TEST_MIN_DURATION_SECONDS_KEY, 10);

    assertDoesNotThrow(
        () -> {
          try (S3STSHttpServer server = new S3STSHttpServer(conf, "s3g-sts")) {
            assertNotNull(server.getHttpAddress());
          }
        });
  }

  /**
   * The secret endpoint expands {@code _HOST} in its SPNEGO principal from the
   * advertised web admin address, not from the bind host, which here is the
   * IPv6 wildcard that no keytab entry can match.
   */
  @Test
  void secretEndpointPrincipalNamesAdvertisedHost() throws Exception {
    OzoneConfiguration conf = newConf();
    conf.set(S3GatewayConfigKeys.OZONE_S3G_WEBADMIN_HTTP_BIND_HOST_KEY, "::");
    conf.set(S3GatewayConfigKeys.OZONE_S3G_WEBADMIN_HTTP_ADDRESS_KEY,
        "s3g1.example.com:" + PortAllocator.getFreePort());
    conf.setBoolean(S3SecretConfigKeys.OZONE_S3G_SECRET_HTTP_ENABLED_KEY, true);
    conf.set(S3GatewayConfigKeys.OZONE_S3G_WEB_AUTHENTICATION_KERBEROS_PRINCIPAL,
        "HTTP/_HOST@EXAMPLE.COM");

    Configuration hadoopConf = new Configuration();
    hadoopConf.set(CommonConfigurationKeysPublic.HADOOP_SECURITY_AUTHENTICATION,
        "kerberos");
    UserGroupInformation.setConfiguration(hadoopConf);
    try (ExposedS3GatewayWebAdminServer server =
        new ExposedS3GatewayWebAdminServer(conf)) {
      FilterHolder secretFilter = server.context().getServletHandler()
          .getFilter("secretAuthentication");
      assertEquals("HTTP/s3g1.example.com@EXAMPLE.COM",
          secretFilter.getInitParameter(KerberosAuthenticationHandler.PRINCIPAL));
      assertEquals(CDI_MODE, server.context().getAttribute(CDI_ATTRIBUTE));
      assertNotNull(server.context().getInitParameter(WeldCdiIntegration.WELD_CONTEXT_ID_KEY));
    } finally {
      UserGroupInformation.reset();
    }
  }

  @Test
  void disabledSecretEndpointSkipsWeldAndPreservesHttpContract() throws Exception {
    OzoneConfiguration conf = newConf();
    conf.set(S3GatewayConfigKeys.OZONE_S3G_WEBADMIN_HTTP_ADDRESS_KEY,
        PortAllocator.localhostWithFreePort());
    conf.setBoolean(S3SecretConfigKeys.OZONE_S3G_SECRET_HTTP_ENABLED_KEY, false);

    try (ExposedS3GatewayWebAdminServer server = new ExposedS3GatewayWebAdminServer(conf)) {
      assertNull(server.context().getAttribute(CDI_ATTRIBUTE));
      assertNull(server.context().getInitParameter(WeldCdiIntegration.WELD_CONTEXT_ID_KEY));
      server.start();
      assertNull(server.context().getServletContext()
          .getAttribute(WeldCdiIntegration.WELD_BEAN_MANAGER_ATTRIBUTE));

      InetSocketAddress addr = server.getHttpAddress();
      assertHttpResponse(addr, "GET", "/health/live", 200, "OK");
      assertHttpResponse(addr, "PUT", "/secret", 400, "S3 Secret endpoint is disabled.");
      assertHttpResponse(addr, "PUT", "/secret/", 400, "S3 Secret endpoint is disabled.");
      assertHttpResponse(addr, "PUT", "/secret/alice", 400, "S3 Secret endpoint is disabled.");
      assertHttpResponse(addr, "DELETE", "/secret", 400, "S3 Secret endpoint is disabled.");
      assertHttpResponse(addr, "DELETE", "/secret/alice", 400, "S3 Secret endpoint is disabled.");
      assertHttpResponse(addr, "GET", "/secret", 405, null);
      assertHttpResponse(addr, "POST", "/secret/alice", 405, null);
      assertHttpResponse(addr, "PUT", "/secret/a/b", 404, null);
    }
  }

  @Test
  void concurrentWeldContextsAreIsolatedAndSurviveSiblingShutdown() throws Exception {
    OzoneConfiguration conf = newConf();
    conf.set(S3GatewayConfigKeys.OZONE_S3G_HTTP_ADDRESS_KEY, PortAllocator.localhostWithFreePort());
    conf.set(S3GatewayConfigKeys.OZONE_S3G_WEBADMIN_HTTP_ADDRESS_KEY, PortAllocator.localhostWithFreePort());
    conf.setBoolean(S3STSConfigKeys.OZONE_S3G_STS_HTTP_ENABLED_KEY, true);
    conf.set(S3STSConfigKeys.OZONE_S3G_STS_HTTP_ADDRESS_KEY, PortAllocator.localhostWithFreePort());

    OzoneConfigurationHolder.resetConfiguration();
    OzoneConfigurationHolder.setConfiguration(conf);
    try {
      // Cycle 1: stop STS first, verify S3G still serves CDI-injected requests, then stop S3G and web admin.
      ExposedS3GatewayHttpServer s3Server = new ExposedS3GatewayHttpServer(conf);
      ExposedS3STSHttpServer stsServer = new ExposedS3STSHttpServer(conf);
      ExposedS3GatewayWebAdminServer webServer = new ExposedS3GatewayWebAdminServer(conf);
      try {
        s3Server.start();
        stsServer.start();
        webServer.start();

        String s3ContextId = s3Server.context().getInitParameter(WeldCdiIntegration.WELD_CONTEXT_ID_KEY);
        String stsContextId = stsServer.context().getInitParameter(WeldCdiIntegration.WELD_CONTEXT_ID_KEY);
        assertNotNull(s3ContextId);
        assertNotNull(stsContextId);
        assertNotEquals(s3ContextId, stsContextId);

        BeanManager s3Bm = (BeanManager) s3Server.context().getServletContext()
            .getAttribute(WeldCdiIntegration.WELD_BEAN_MANAGER_ATTRIBUTE);
        BeanManager stsBm = (BeanManager) stsServer.context().getServletContext()
            .getAttribute(WeldCdiIntegration.WELD_BEAN_MANAGER_ATTRIBUTE);
        assertNotNull(s3Bm);
        assertNotNull(stsBm);
        assertNotSame(s3Bm, stsBm);

        // Stop STS first; S3G must continue serving CDI-injected requests cleanly.
        stsServer.stop();
        HttpResponse s3Resp = sendRequest(s3Server.getHttpAddress(), "GET", "/");
        assertEquals(403, s3Resp.status, s3Resp.body);
        assertTrue(s3Resp.body.contains("<Error>") || s3Resp.body.contains("InvalidRequest"), s3Resp.body);
      } finally {
        s3Server.close();
        stsServer.close();
        webServer.close();
      }

      // Cycle 2: start again and stop in reverse order (S3G first, then STS) to verify repeated lifecycle safety.
      conf.set(S3GatewayConfigKeys.OZONE_S3G_HTTP_ADDRESS_KEY, PortAllocator.localhostWithFreePort());
      conf.set(S3STSConfigKeys.OZONE_S3G_STS_HTTP_ADDRESS_KEY, PortAllocator.localhostWithFreePort());
      ExposedS3GatewayHttpServer s3Server2 = new ExposedS3GatewayHttpServer(conf);
      ExposedS3STSHttpServer stsServer2 = new ExposedS3STSHttpServer(conf);
      try {
        s3Server2.start();
        stsServer2.start();
        s3Server2.stop();
        HttpResponse stsResp = sendRequest(stsServer2.getHttpAddress(), "POST", "/");
        assertTrue(stsResp.status == 400 || stsResp.status == 403,
            "Unexpected STS status after S3G stop: " + stsResp.status + " body=" + stsResp.body);
        stsServer2.stop();
      } finally {
        s3Server2.close();
        stsServer2.close();
      }
    } finally {
      OzoneConfigurationHolder.resetConfiguration();
    }
  }

  private static void assertHttpResponse(InetSocketAddress addr, String method, String path,
      int expectedStatus, String expectedTrimmedBody) throws IOException {
    HttpResponse resp = sendRequest(addr, method, path);
    assertEquals(expectedStatus, resp.status, method + " " + path + " body=" + resp.body);
    if (expectedTrimmedBody != null) {
      assertEquals(expectedTrimmedBody, resp.body.trim(), method + " " + path);
    }
  }

  private static HttpResponse sendRequest(InetSocketAddress addr, String method, String path) throws IOException {
    URI uri = URI.create("http://127.0.0.1:" + addr.getPort() + path);
    HttpURLConnection conn = (HttpURLConnection) uri.toURL().openConnection(Proxy.NO_PROXY);
    conn.setRequestMethod(method);
    conn.setConnectTimeout(5_000);
    conn.setReadTimeout(5_000);
    if ("PUT".equals(method) || "POST".equals(method)) {
      conn.setDoOutput(true);
      conn.getOutputStream().close();
    }
    try {
      int status = conn.getResponseCode();
      InputStream stream = status >= 400 ? conn.getErrorStream() : conn.getInputStream();
      String body = stream == null ? "" : new String(stream.readAllBytes(), UTF_8);
      return new HttpResponse(status, body);
    } finally {
      conn.disconnect();
    }
  }

  private static final class HttpResponse {
    private final int status;
    private final String body;

    private HttpResponse(int status, String body) {
      this.status = status;
      this.body = body;
    }
  }

  @Test
  void localHealthFilterServesSinglePortProbesAndPreservesS3Namespace() throws Exception {
    OzoneConfiguration conf = newConf();
    conf.set(S3GatewayConfigKeys.OZONE_S3G_HTTP_ADDRESS_KEY, PortAllocator.localhostWithFreePort());
    conf.set(S3GatewayConfigKeys.OZONE_S3G_DOMAIN_NAME, "example.test,s3.example.test");
    AtomicBoolean trafficEnabled = new AtomicBoolean(false);
    AtomicBoolean ready = new AtomicBoolean(false);
    LocalS3HealthFilter filter = new LocalS3HealthFilter(conf, trafficEnabled::get, ready::get);

    OzoneConfigurationHolder.resetConfiguration();
    OzoneConfigurationHolder.setConfiguration(conf);
    try (S3GatewayHttpServer server = new S3GatewayHttpServer(conf, "s3gateway", null, filter)) {
      server.start();
      InetSocketAddress addr = server.getHttpAddress();

      // Before readiness: /-/live is 200 OK; gated live aliases and readiness are 503 NOT READY; S3 is gated 503 XML.
      assertHttpResponse(addr, "GET", "/-/live", 200, "OK");
      assertHttpResponse(addr, "HEAD", "/-/live", 200, null);
      for (String gatedLivePath : new String[]{"/health/live", "/minio/health/live"}) {
        assertHttpResponse(addr, "GET", gatedLivePath, 503, "NOT READY");
        assertHttpResponse(addr, "HEAD", gatedLivePath, 503, null);
      }
      for (String readyPath : new String[]{"/-/ready", "/health/ready", "/minio/health/ready"}) {
        assertHttpResponse(addr, "GET", readyPath, 503, "NOT READY");
        assertHttpResponse(addr, "HEAD", readyPath, 503, null);
      }
      HttpResponse gated = sendRequest(addr, "GET", "/");
      assertEquals(503, gated.status, gated.body);
      assertTrue(gated.body.contains("<Code>ServiceUnavailable</Code>"), gated.body);

      // Signed, query-string, virtual-host, and mutating requests must never be hijacked by health paths.
      HttpResponse signedHealth = sendRequestWithHeaders(addr, "GET", "/health/ready",
          "Authorization", "AWS4-HMAC-SHA256 Credential=admin/20261230/us-east-1/s3/aws4_request");
      assertEquals(503, signedHealth.status, signedHealth.body);
      assertTrue(signedHealth.body.contains("<Code>ServiceUnavailable</Code>"), signedHealth.body);

      HttpResponse queryHealth = sendRequest(addr, "GET", "/health/ready?X-Amz-Signature=deadbeef");
      assertEquals(503, queryHealth.status, queryHealth.body);
      assertTrue(queryHealth.body.contains("<Code>ServiceUnavailable</Code>"), queryHealth.body);

      HttpResponse bareQueryHealth = sendRequest(addr, "GET", "/-/ready?");
      assertEquals(503, bareQueryHealth.status, bareQueryHealth.body);
      assertTrue(bareQueryHealth.body.contains("<Code>ServiceUnavailable</Code>"), bareQueryHealth.body);

      // Virtual-host bucket under longest matching domain passes through; exact gateway domain stays path-style.
      HttpResponse vhostHealth = sendRawHttpGet(addr, "/health/ready", "bucket.s3.example.test");
      assertEquals(503, vhostHealth.status, vhostHealth.body);
      assertTrue(vhostHealth.body.contains("<Code>ServiceUnavailable</Code>"), vhostHealth.body);

      HttpResponse putHealth = sendRequest(addr, "PUT", "/health/ready");
      assertEquals(503, putHealth.status, putHealth.body);
      assertTrue(putHealth.body.contains("<Code>ServiceUnavailable</Code>"), putHealth.body);

      // Once traffic and readiness flip on: readiness and gated live aliases return 200; S3 traffic reaches Jersey.
      trafficEnabled.set(true);
      ready.set(true);
      filter.releaseStartupGate(true);
      for (String livePath : new String[]{"/-/live", "/health/live", "/minio/health/live"}) {
        assertHttpResponse(addr, "GET", livePath, 200, "OK");
      }
      for (String readyPath : new String[]{"/-/ready", "/health/ready", "/minio/health/ready"}) {
        assertHttpResponse(addr, "GET", readyPath, 200, "READY");
        assertHttpResponse(addr, "HEAD", readyPath, 200, null);
      }
      // Exact match to overlapping domain s3.example.test must remain path-style and serve the health probe.
      HttpResponse exactDomainHealth = sendRawHttpGet(addr, "/health/ready", "s3.example.test");
      assertEquals(200, exactDomainHealth.status, exactDomainHealth.body);
      assertEquals("READY", exactDomainHealth.body.trim());

      HttpResponse unauthS3 = sendRequest(addr, "GET", "/");
      assertEquals(403, unauthS3.status, unauthS3.body);
    } finally {
      OzoneConfigurationHolder.resetConfiguration();
    }
  }

  @Test
  void localHealthFilterHoldsEarlyS3TrafficUntilStartupGateReleases() throws Exception {
    OzoneConfiguration conf = newConf();
    conf.set(S3GatewayConfigKeys.OZONE_S3G_HTTP_ADDRESS_KEY, PortAllocator.localhostWithFreePort());
    AtomicBoolean trafficEnabled = new AtomicBoolean(false);
    AtomicBoolean ready = new AtomicBoolean(false);
    LocalS3HealthFilter filter = new LocalS3HealthFilter(
        conf, trafficEnabled::get, ready::get, "secret-boot-token", 5_000L);

    OzoneConfigurationHolder.resetConfiguration();
    OzoneConfigurationHolder.setConfiguration(conf);
    ExecutorService clientPool = Executors.newSingleThreadExecutor();
    try (S3GatewayHttpServer server = new S3GatewayHttpServer(conf, "s3gateway", null, filter)) {
      server.start();
      InetSocketAddress addr = server.getHttpAddress();

      // External request arrives while cluster is still starting; it waits instead of failing 503.
      Future<HttpResponse> earlyCall = clientPool.submit(() -> sendRequest(addr, "GET", "/"));
      // Readiness stays non-blocking 503 while external request is held.
      assertHttpResponse(addr, "GET", "/-/ready", 503, "NOT READY");
      assertFalse(earlyCall.isDone());

      // Bootstrap token passes through once trafficEnabled flips, while external call still waits for startupGate.
      trafficEnabled.set(true);
      HttpResponse bootstrapResp = sendRequestWithHeaders(addr, "GET", "/",
          LocalS3HealthFilter.LOCAL_BOOTSTRAP_HEADER, "secret-boot-token");
      assertEquals(403, bootstrapResp.status, bootstrapResp.body);
      assertFalse(earlyCall.isDone());

      // Releasing the startup gate unblocks the held external call into Jersey cleanly.
      ready.set(true);
      filter.releaseStartupGate(true);
      HttpResponse releasedResp = earlyCall.get(5, TimeUnit.SECONDS);
      assertEquals(403, releasedResp.status, releasedResp.body);
    } finally {
      clientPool.shutdownNow();
      OzoneConfigurationHolder.resetConfiguration();
    }
  }

  @Test
  void newlyConstructedGatewayIsNotReadyBeforeStart() throws Exception {
    Gateway gateway = new Gateway();
    assertFalse(gateway.isReady());

    // Four-argument supplier-only overload must honor suppliers directly without waiting on a startup latch.
    OzoneConfiguration conf = newConf();
    conf.set(S3GatewayConfigKeys.OZONE_S3G_HTTP_ADDRESS_KEY, PortAllocator.localhostWithFreePort());
    conf.setBoolean(S3GatewayConfigKeys.OZONE_S3G_WEBADMIN_HTTP_ENABLED_KEY, false);
    AtomicBoolean traffic = new AtomicBoolean(false);
    AtomicBoolean ready = new AtomicBoolean(false);
    gateway.getCmd().parseArgs();
    try {
      gateway.startEmbeddedForLocal(conf, null, traffic::get, ready::get);
      InetSocketAddress addr = gateway.getHttpAddress();
      assertFalse(gateway.isReady());
      assertHttpResponse(addr, "GET", "/-/ready", 503, "NOT READY");
      assertEquals(503, sendRequest(addr, "GET", "/").status);

      traffic.set(true);
      ready.set(true);
      assertTrue(gateway.isReady());
      assertHttpResponse(addr, "GET", "/-/ready", 200, "READY");
      assertHttpResponse(addr, "GET", "/minio/health/live", 200, "OK");
      assertEquals(403, sendRequest(addr, "GET", "/").status);
    } finally {
      gateway.stop();
      OzoneConfigurationHolder.resetConfiguration();
    }
    assertFalse(gateway.isReady());
  }

  private static HttpResponse sendRawHttpGet(InetSocketAddress addr, String path, String hostHeader)
      throws IOException {
    try (Socket socket = new Socket("127.0.0.1", addr.getPort())) {
      socket.setSoTimeout(5_000);
      String rawRequest = "GET " + path + " HTTP/1.1\r\n"
          + "Host: " + hostHeader + "\r\n"
          + "Connection: close\r\n\r\n";
      OutputStream out = socket.getOutputStream();
      out.write(rawRequest.getBytes(UTF_8));
      out.flush();
      String rawResponse = new String(socket.getInputStream().readAllBytes(), UTF_8);
      int lineEnd = rawResponse.indexOf("\r\n");
      String statusLine = lineEnd >= 0 ? rawResponse.substring(0, lineEnd) : rawResponse;
      int status = Integer.parseInt(statusLine.split(" ")[1]);
      int bodyStart = rawResponse.indexOf("\r\n\r\n");
      String body = bodyStart >= 0 ? rawResponse.substring(bodyStart + 4) : "";
      return new HttpResponse(status, body);
    }
  }

  private static HttpResponse sendRequestWithHeaders(InetSocketAddress addr, String method, String path,
      String headerName, String headerValue) throws IOException {
    URI uri = URI.create("http://127.0.0.1:" + addr.getPort() + path);
    HttpURLConnection conn = (HttpURLConnection) uri.toURL().openConnection(Proxy.NO_PROXY);
    try {
      conn.setRequestMethod(method);
      if (headerName != null && headerValue != null) {
        conn.setRequestProperty(headerName, headerValue);
      }
      if ("PUT".equals(method)) {
        conn.setDoOutput(true);
        conn.setFixedLengthStreamingMode(0);
        conn.getOutputStream().close();
      }
      int status = conn.getResponseCode();
      InputStream stream = status >= 400 ? conn.getErrorStream() : conn.getInputStream();
      String body = stream == null ? "" : new String(stream.readAllBytes(), UTF_8);
      return new HttpResponse(status, body);
    } finally {
      conn.disconnect();
    }
  }

  private OzoneConfiguration newConf() {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set(OzoneConfigKeys.OZONE_HTTP_BASEDIR,
        tempDir.resolve("http").toString());
    return conf;
  }

  /** Exposes the web app context, which BaseHttpServer keeps protected. */
  private static final class ExposedS3GatewayHttpServer
      extends S3GatewayHttpServer {

    ExposedS3GatewayHttpServer(MutableConfigurationSource conf)
        throws IOException {
      super(conf, "s3gateway");
    }

    WebAppContext context() {
      return getWebAppContext();
    }
  }

  /** Exposes the web app context, which BaseHttpServer keeps protected. */
  private static final class ExposedS3GatewayWebAdminServer
      extends S3GatewayWebAdminServer {

    ExposedS3GatewayWebAdminServer(MutableConfigurationSource conf)
        throws IOException {
      super(conf, "s3g-web");
    }

    WebAppContext context() {
      return getWebAppContext();
    }
  }

  /** Exposes the web app context, which BaseHttpServer keeps protected. */
  private static final class ExposedS3STSHttpServer
      extends S3STSHttpServer {

    ExposedS3STSHttpServer(MutableConfigurationSource conf)
        throws IOException {
      super(conf, "s3g-sts");
    }

    WebAppContext context() {
      return getWebAppContext();
    }
  }
}
