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
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import javax.servlet.FilterChain;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.metrics2.lib.DefaultMetricsSystem;
import org.apache.hadoop.ozone.OzoneConfigKeys;
import org.apache.hadoop.ozone.s3.signature.LocalS3AuthVerifier;
import org.apache.ozone.test.GenericTestUtils.PortAllocator;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;

/**
 * Tests {@link LocalS3CorsPolicy} and {@link LocalS3CorsFilter} for embedded {@code ozone local}.
 */
@Execution(ExecutionMode.SAME_THREAD)
class TestLocalS3CorsFilter {

  private static final HttpClient HTTP_CLIENT = HttpClient.newBuilder()
      .version(HttpClient.Version.HTTP_1_1)
      .connectTimeout(Duration.ofSeconds(5))
      .build();

  @TempDir
  private Path tempDir;

  private static boolean previousMetricsMiniClusterMode;

  @BeforeAll
  static void enableMiniClusterMetrics() {
    previousMetricsMiniClusterMode = DefaultMetricsSystem.inMiniClusterMode();
    DefaultMetricsSystem.setMiniClusterMode(true);
  }

  @AfterAll
  static void restoreMetrics() {
    DefaultMetricsSystem.shutdown();
    DefaultMetricsSystem.setMiniClusterMode(previousMetricsMiniClusterMode);
  }

  @Test
  void loopbackPolicyAllowsOnlyExactLoopbackHttpOrigins() {
    LocalS3CorsPolicy policy = LocalS3CorsPolicy.loopbackOnly();
    assertTrue(policy.isLoopbackOnly());
    assertFalse(policy.isWildcard());

    assertEquals("http://localhost:3000", policy.resolveAllowOrigin("http://localhost:3000"));
    assertEquals("https://localhost:8443", policy.resolveAllowOrigin("https://localhost:8443"));
    assertEquals("http://localhost", policy.resolveAllowOrigin("http://localhost"));
    assertEquals("http://127.0.0.1:5173", policy.resolveAllowOrigin("http://127.0.0.1:5173"));
    assertEquals("https://127.0.0.1", policy.resolveAllowOrigin("https://127.0.0.1"));
    assertEquals("http://[::1]:8080", policy.resolveAllowOrigin("http://[::1]:8080"));
    assertEquals("http://[0:0:0:0:0:0:0:1]:8080", policy.resolveAllowOrigin("http://[0:0:0:0:0:0:0:1]:8080"));
    assertEquals("https://[::1]", policy.resolveAllowOrigin("https://[::1]"));

    assertNull(policy.resolveAllowOrigin("http://[::::1]:8080"));
    assertNull(policy.resolveAllowOrigin("http://localhost.evil.com"));
    assertNull(policy.resolveAllowOrigin("http://127.0.0.1.evil.com:3000"));
    assertNull(policy.resolveAllowOrigin("http://evil.com:3000"));
    assertNull(policy.resolveAllowOrigin("null"));
    assertNull(policy.resolveAllowOrigin("*"));
    assertNull(policy.resolveAllowOrigin("file://localhost"));
    assertNull(policy.resolveAllowOrigin("http://localhost:3000/path"));
    assertNull(policy.resolveAllowOrigin("http://user@localhost:3000"));
    assertNull(policy.resolveAllowOrigin("http://localhost:0"));
    assertNull(policy.resolveAllowOrigin("http://localhost:+80"));
    assertNull(policy.resolveAllowOrigin("http://localhost:70000"));
    assertNull(policy.resolveAllowOrigin("http://localhost\r\nX-Injected: 1"));
  }

  @Test
  void explicitAndWildcardPoliciesValidateAndMatchOrigins() {
    LocalS3CorsPolicy explicit = LocalS3CorsPolicy.ofOrigins(
        List.of("HTTP://APP.EXAMPLE.TEST:80", "https://studio.example.test:8443", "http://[::1]:5173"));
    assertFalse(explicit.isLoopbackOnly());
    assertFalse(explicit.isWildcard());

    assertEquals("http://app.example.test", explicit.resolveAllowOrigin("http://app.example.test"));
    assertEquals("http://app.example.test:80", explicit.resolveAllowOrigin("http://app.example.test:80"));
    assertEquals("https://studio.example.test:8443", explicit.resolveAllowOrigin("https://studio.example.test:8443"));
    assertEquals("http://[::1]:5173", explicit.resolveAllowOrigin("http://[::1]:5173"));
    assertEquals("http://[0:0:0:0:0:0:0:1]:5173", explicit.resolveAllowOrigin("http://[0:0:0:0:0:0:0:1]:5173"));
    assertNull(explicit.resolveAllowOrigin("http://app.example.test:8080"));
    assertNull(explicit.resolveAllowOrigin("http://localhost:3000"));

    LocalS3CorsPolicy wildcard = LocalS3CorsPolicy.ofOrigins(Collections.singletonList("*"));
    assertTrue(wildcard.isWildcard());
    assertEquals("*", wildcard.resolveAllowOrigin("https://anywhere.example"));
    assertEquals("*", wildcard.resolveAllowOrigin("null"));
    assertNull(wildcard.resolveAllowOrigin("http://bad\r\norigin"));

    assertThrows(IllegalArgumentException.class, () -> LocalS3CorsPolicy.validateAndNormalizeOrigin(""));
    assertThrows(IllegalArgumentException.class,
        () -> LocalS3CorsPolicy.validateAndNormalizeOrigin("http://localhost:3000/"));
    assertThrows(IllegalArgumentException.class,
        () -> LocalS3CorsPolicy.validateAndNormalizeOrigin("ftp://localhost:3000"));
    assertThrows(IllegalArgumentException.class,
        () -> LocalS3CorsPolicy.validateAndNormalizeOrigin("http://user@localhost:3000"));
    assertThrows(IllegalArgumentException.class,
        () -> LocalS3CorsPolicy.validateAndNormalizeOrigin("http://localhost:99999"));
  }

  @Test
  void corsFilterHandlesPreflightErrorHeadersAndPreservesSigV4Auth() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set(OzoneConfigKeys.OZONE_HTTP_BASEDIR, tempDir.resolve("http").toString());
    conf.set(S3GatewayConfigKeys.OZONE_S3G_HTTP_ADDRESS_KEY, PortAllocator.localhostWithFreePort());
    LocalS3AuthVerifier verifier = new LocalS3AuthVerifier("admin", "admin123", "us-east-1");
    LocalS3HealthFilter healthFilter = new LocalS3HealthFilter(conf, () -> true, () -> true);
    LocalS3CorsFilter corsFilter = new LocalS3CorsFilter(LocalS3CorsPolicy.loopbackOnly());

    OzoneConfigurationHolder.resetConfiguration();
    OzoneConfigurationHolder.setConfiguration(conf);
    try (S3GatewayHttpServer server =
        new S3GatewayHttpServer(conf, "s3gateway", verifier, healthFilter, corsFilter)) {
      server.start();
      InetSocketAddress addr = server.getHttpAddress();

      // Allowed loopback preflight succeeds 204 without SigV4 credentials.
      HttpResult preflightOk = sendRequest(addr, "OPTIONS", "/my-bucket/key", Map.of(
          "Origin", "http://localhost:3000",
          "Access-Control-Request-Method", "PUT",
          "Access-Control-Request-Headers", "authorization, x-amz-content-sha256, x-amz-meta-custom"));
      assertEquals(204, preflightOk.status, preflightOk.body);
      assertEquals("http://localhost:3000", preflightOk.header("Access-Control-Allow-Origin"));
      assertEquals(LocalS3CorsFilter.ALLOWED_METHODS_HEADER, preflightOk.header("Access-Control-Allow-Methods"));
      assertEquals("authorization, x-amz-content-sha256, x-amz-meta-custom",
          preflightOk.header("Access-Control-Allow-Headers"));
      assertEquals("3600", preflightOk.header("Access-Control-Max-Age"));
      assertTrue(preflightOk.varyContains("Origin"), preflightOk.varyHeader());
      assertTrue(preflightOk.varyContains("Access-Control-Request-Method"), preflightOk.varyHeader());
      assertTrue(preflightOk.varyContains("Access-Control-Request-Headers"), preflightOk.varyHeader());

      // Disallowed origin preflight is rejected 403 without ACAO.
      HttpResult preflightBadOrigin = sendRequest(addr, "OPTIONS", "/my-bucket/key", Map.of(
          "Origin", "http://localhost.evil.com",
          "Access-Control-Request-Method", "GET"));
      assertEquals(403, preflightBadOrigin.status, preflightBadOrigin.body);
      assertNull(preflightBadOrigin.header("Access-Control-Allow-Origin"));
      assertTrue(preflightBadOrigin.varyContains("Origin"), preflightBadOrigin.varyHeader());

      // Disallowed method preflight is rejected 403 without ACAO.
      HttpResult preflightBadMethod = sendRequest(addr, "OPTIONS", "/my-bucket/key", Map.of(
          "Origin", "http://127.0.0.1:5173",
          "Access-Control-Request-Method", "PATCH"));
      assertEquals(403, preflightBadMethod.status, preflightBadMethod.body);
      assertNull(preflightBadMethod.header("Access-Control-Allow-Origin"));

      // Malformed requested header token is rejected 400.
      HttpResult preflightBadHeader = sendRequest(addr, "OPTIONS", "/my-bucket/key", Map.of(
          "Origin", "http://localhost:3000",
          "Access-Control-Request-Method", "GET",
          "Access-Control-Request-Headers", "bad header name"));
      assertEquals(400, preflightBadHeader.status, preflightBadHeader.body);
      assertNull(preflightBadHeader.header("Access-Control-Allow-Origin"));

      // Non-preflight OPTIONS (no Access-Control-Request-Method) must still hit SigV4 auth.
      HttpResult nonPreflightOptions = sendRequest(addr, "OPTIONS", "/my-bucket/key", Map.of(
          "Origin", "http://localhost:3000"));
      assertEquals(403, nonPreflightOptions.status, nonPreflightOptions.body);
      assertEquals("http://localhost:3000", nonPreflightOptions.header("Access-Control-Allow-Origin"));

      // Actual unsigned GET with allowed origin still fails SigV4 403, AND exposes CORS headers on the error.
      HttpResult unsignedGetAllowed = sendRequest(addr, "GET", "/", Map.of(
          "Origin", "http://[::1]:5173"));
      assertEquals(403, unsignedGetAllowed.status, unsignedGetAllowed.body);
      assertEquals("http://[::1]:5173", unsignedGetAllowed.header("Access-Control-Allow-Origin"));
      assertEquals(LocalS3CorsFilter.EXPOSED_HEADERS, unsignedGetAllowed.header("Access-Control-Expose-Headers"));
      assertTrue(unsignedGetAllowed.varyContains("Origin"), unsignedGetAllowed.varyHeader());

      // Actual unsigned GET with disallowed origin gets 403 with NO Access-Control-Allow-Origin.
      HttpResult unsignedGetDisallowed = sendRequest(addr, "GET", "/", Map.of(
          "Origin", "https://evil.example"));
      assertEquals(403, unsignedGetDisallowed.status, unsignedGetDisallowed.body);
      assertNull(unsignedGetDisallowed.header("Access-Control-Allow-Origin"));
      assertNull(unsignedGetDisallowed.header("Access-Control-Expose-Headers"));
      assertTrue(unsignedGetDisallowed.varyContains("Origin"), unsignedGetDisallowed.varyHeader());

      // Ordinary request without Origin under dynamic loopback policy still emits Vary: Origin for HTTP caches.
      HttpResult noOriginGet = sendRequest(addr, "GET", "/", Collections.emptyMap());
      assertEquals(403, noOriginGet.status, noOriginGet.body);
      assertNull(noOriginGet.header("Access-Control-Allow-Origin"));
      assertTrue(noOriginGet.varyContains("Origin"), noOriginGet.varyHeader());
    } finally {
      OzoneConfigurationHolder.resetConfiguration();
    }

    // Wildcard policy emits '*' consistently even when Origin is absent, without Vary: Origin.
    conf.set(S3GatewayConfigKeys.OZONE_S3G_HTTP_ADDRESS_KEY, PortAllocator.localhostWithFreePort());
    OzoneConfigurationHolder.resetConfiguration();
    OzoneConfigurationHolder.setConfiguration(conf);
    try (S3GatewayHttpServer wildcardServer = new S3GatewayHttpServer(
        conf, "s3gateway", verifier, healthFilter,
        new LocalS3CorsFilter(LocalS3CorsPolicy.ofOrigins(Collections.singletonList("*"))))) {
      wildcardServer.start();
      HttpResult noOriginWildcard = sendRequest(wildcardServer.getHttpAddress(), "GET", "/", Collections.emptyMap());
      assertEquals(403, noOriginWildcard.status, noOriginWildcard.body);
      assertEquals("*", noOriginWildcard.header("Access-Control-Allow-Origin"));
      assertEquals(LocalS3CorsFilter.EXPOSED_HEADERS, noOriginWildcard.header("Access-Control-Expose-Headers"));
      assertFalse(noOriginWildcard.varyContains("Origin"), noOriginWildcard.varyHeader());
    } finally {
      OzoneConfigurationHolder.resetConfiguration();
    }
  }

  @Test
  void standaloneServerDoesNotInstallLocalCorsFilter() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set(OzoneConfigKeys.OZONE_HTTP_BASEDIR, tempDir.resolve("http-standalone").toString());
    conf.set(S3GatewayConfigKeys.OZONE_S3G_HTTP_ADDRESS_KEY, PortAllocator.localhostWithFreePort());

    OzoneConfigurationHolder.resetConfiguration();
    OzoneConfigurationHolder.setConfiguration(conf);
    try (S3GatewayHttpServer server = new S3GatewayHttpServer(conf, "s3gateway")) {
      server.start();
      InetSocketAddress addr = server.getHttpAddress();

      HttpResult preflight = sendRequest(addr, "OPTIONS", "/bucket/key", Map.of(
          "Origin", "http://localhost:3000",
          "Access-Control-Request-Method", "GET"));
      assertEquals(403, preflight.status, preflight.body);
      assertNull(preflight.header("Access-Control-Allow-Origin"));
    } finally {
      OzoneConfigurationHolder.resetConfiguration();
    }
  }

  @Test
  void corsResponseWrapperReappliesHeadersAfterResetAndPreservesDownstreamVary() throws Exception {
    LocalS3CorsFilter filter = new LocalS3CorsFilter(LocalS3CorsPolicy.loopbackOnly());
    HttpServletRequest req = mock(HttpServletRequest.class);
    when(req.getMethod()).thenReturn("GET");
    when(req.getHeader("Origin")).thenReturn("http://localhost:3000");
    HttpServletResponse resp = mock(HttpServletResponse.class);
    when(resp.getHeaders("Vary")).thenReturn(List.of("Accept-Encoding"));

    FilterChain chain = (servletReq, servletResp) -> {
      HttpServletResponse httpResp = (HttpServletResponse) servletResp;
      httpResp.reset();
      httpResp.sendError(HttpServletResponse.SC_INTERNAL_SERVER_ERROR, "boom");
    };

    filter.doFilter(req, resp, chain);

    verify(resp).reset();
    verify(resp).sendError(HttpServletResponse.SC_INTERNAL_SERVER_ERROR, "boom");
    verify(resp, org.mockito.Mockito.atLeastOnce())
        .setHeader(LocalS3CorsFilter.HEADER_ALLOW_ORIGIN, "http://localhost:3000");
    verify(resp, org.mockito.Mockito.atLeastOnce())
        .setHeader(LocalS3CorsFilter.HEADER_EXPOSE_HEADERS, LocalS3CorsFilter.EXPOSED_HEADERS);
    verify(resp, org.mockito.Mockito.atLeastOnce())
        .addHeader(LocalS3CorsFilter.HEADER_VARY, "Origin");
  }

  private static HttpResult sendRequest(InetSocketAddress addr, String method, String path,
      Map<String, String> headers) throws IOException, InterruptedException {
    HttpRequest.Builder reqBuilder = HttpRequest.newBuilder()
        .uri(URI.create("http://127.0.0.1:" + addr.getPort() + path))
        .timeout(Duration.ofSeconds(5))
        .method(method, HttpRequest.BodyPublishers.noBody());
    for (Map.Entry<String, String> entry : headers.entrySet()) {
      reqBuilder.header(entry.getKey(), entry.getValue());
    }
    HttpResponse<byte[]> resp = HTTP_CLIENT.send(reqBuilder.build(), HttpResponse.BodyHandlers.ofByteArray());
    String body = resp.body() == null ? "" : new String(resp.body(), UTF_8);
    return new HttpResult(resp.statusCode(), body, resp.headers().map());
  }

  private static final class HttpResult {
    private final int status;
    private final String body;
    private final Map<String, List<String>> headers;

    private HttpResult(int status, String body, Map<String, List<String>> headers) {
      this.status = status;
      this.body = body;
      this.headers = headers;
    }

    private String header(String name) {
      for (Map.Entry<String, List<String>> entry : headers.entrySet()) {
        if (entry.getKey() != null && entry.getKey().equalsIgnoreCase(name)) {
          List<String> values = entry.getValue();
          return values == null || values.isEmpty() ? null : String.join(", ", values);
        }
      }
      return null;
    }

    private String varyHeader() {
      String value = header("Vary");
      return value == null ? "" : value;
    }

    private boolean varyContains(String token) {
      for (String part : varyHeader().split(",")) {
        if (token.equalsIgnoreCase(part.trim())) {
          return true;
        }
      }
      return false;
    }
  }
}
