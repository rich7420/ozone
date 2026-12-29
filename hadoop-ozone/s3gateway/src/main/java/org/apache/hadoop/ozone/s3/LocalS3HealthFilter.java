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

import com.google.common.net.HostAndPort;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import javax.servlet.Filter;
import javax.servlet.FilterChain;
import javax.servlet.FilterConfig;
import javax.servlet.ServletException;
import javax.servlet.ServletRequest;
import javax.servlet.ServletResponse;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import org.apache.hadoop.hdds.conf.ConfigurationSource;
import org.apache.hadoop.hdds.server.http.HttpServer2;

/**
 * Headless single-port liveness, readiness, and startup-gate filter installed only when
 * {@link Gateway} runs embedded inside {@code ozone local}.
 *
 * <p>Only unsigned, query-less, path-style {@code GET}/{@code HEAD} requests targeting
 * {@code /-/live}, {@code /-/ready}, {@code /health/live}, {@code /health/ready},
 * {@code /minio/health/live}, or {@code /minio/health/ready} are intercepted. Signed requests,
 * presigned URLs, virtual-host-style requests, and non-GET/HEAD methods always pass through
 * to the S3 API so buckets named {@code health} or {@code minio} remain accessible with
 * signed S3 clients.
 *
 * <p>While the local cluster finishes booting in parallel with S3 Gateway initialization,
 * non-health external requests wait boundedly on {@link #startupGate} instead of failing
 * immediately with {@code 503}, so TCP-port wait strategies (e.g. Testcontainers or
 * {@code wait-for-it}) succeed cleanly on their first S3 call once the cluster is ready.
 */
final class LocalS3HealthFilter implements Filter {

  static final String CANONICAL_READY_PATH = "/-/ready";
  static final String CANONICAL_LIVE_PATH = "/-/live";
  static final String LOCAL_BOOTSTRAP_HEADER = "X-Ozone-Local-Bootstrap";
  static final long DEFAULT_STARTUP_HOLD_MILLIS = 30_000L;
  private static final int DEFAULT_JETTY_MAX_THREADS = 200;
  private static final int MAX_CONCURRENT_HELD_REQUESTS = 64;

  private static final Set<String> GATED_LIVENESS_PATHS = Set.of(
      "/health/live", "/minio/health/live");
  private static final Set<String> READINESS_PATHS = Set.of(
      CANONICAL_READY_PATH, "/health/ready", "/minio/health/ready");
  private static final String SERVICE_UNAVAILABLE_XML =
      "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
          + "<Error><Code>ServiceUnavailable</Code>"
          + "<Message>Local S3 Gateway is starting up.</Message></Error>";

  private final BooleanSupplier trafficEnabled;
  private final BooleanSupplier readinessCheck;
  private final String[] virtualHostDomains;
  private final byte[] bootstrapTokenBytes;
  private final long startupHoldMillis;
  private final int maxHeldRequests;
  private final AtomicInteger heldRequests = new AtomicInteger();
  private final CountDownLatch startupGate = new CountDownLatch(1);
  private volatile boolean startupSucceeded;

  LocalS3HealthFilter(ConfigurationSource conf, BooleanSupplier trafficEnabled, BooleanSupplier readinessCheck) {
    this(conf, trafficEnabled, readinessCheck, null, 0L);
  }

  LocalS3HealthFilter(ConfigurationSource conf, BooleanSupplier trafficEnabled, BooleanSupplier readinessCheck,
      String bootstrapToken, long startupHoldMillis) {
    this.trafficEnabled = Objects.requireNonNull(trafficEnabled, "trafficEnabled");
    this.readinessCheck = Objects.requireNonNull(readinessCheck, "readinessCheck");
    this.bootstrapTokenBytes = (bootstrapToken != null && !bootstrapToken.isEmpty())
        ? bootstrapToken.getBytes(StandardCharsets.UTF_8) : null;
    this.startupHoldMillis = Math.max(0L, startupHoldMillis);
    int configuredMaxThreads = conf.getInt(HttpServer2.HTTP_MAX_THREADS_KEY, DEFAULT_JETTY_MAX_THREADS);
    int effectiveMaxThreads = configuredMaxThreads > 0 ? configuredMaxThreads : DEFAULT_JETTY_MAX_THREADS;
    // Reserve at least half of Jetty's worker pool so internal bootstrap/health probes cannot starve.
    this.maxHeldRequests = Math.max(1, Math.min(MAX_CONCURRENT_HELD_REQUESTS, effectiveMaxThreads / 2));
    String[] rawDomains = conf.getTrimmedStrings(S3GatewayConfigKeys.OZONE_S3G_DOMAIN_NAME);
    this.virtualHostDomains = rawDomains == null ? new String[0]
        : Arrays.stream(rawDomains)
            .filter(d -> d != null && !d.isEmpty())
            .map(d -> d.toLowerCase(Locale.ROOT))
            .toArray(String[]::new);
  }

  void releaseStartupGate(boolean succeeded) {
    if (succeeded) {
      startupSucceeded = true;
    }
    startupGate.countDown();
  }

  @Override
  public void init(FilterConfig filterConfig) {
  }

  @Override
  public void doFilter(ServletRequest request, ServletResponse response, FilterChain chain)
      throws IOException, ServletException {
    if (!(request instanceof HttpServletRequest) || !(response instanceof HttpServletResponse)) {
      chain.doFilter(request, response);
      return;
    }
    HttpServletRequest httpRequest = (HttpServletRequest) request;
    HttpServletResponse httpResponse = (HttpServletResponse) response;
    if (tryServeHealthProbe(httpRequest, httpResponse)) {
      return;
    }
    if (!awaitTrafficAdmission(httpRequest)) {
      writeStartingResponse(httpRequest, httpResponse);
      return;
    }
    chain.doFilter(request, response);
  }

  @Override
  public void destroy() {
    startupGate.countDown();
  }

  private boolean awaitTrafficAdmission(HttpServletRequest request) {
    if (isBootstrapRequest(request)) {
      return trafficEnabled.getAsBoolean();
    }
    if (startupHoldMillis <= 0L) {
      return trafficEnabled.getAsBoolean();
    }
    if (startupGate.getCount() == 0L) {
      return startupSucceeded && trafficEnabled.getAsBoolean();
    }
    int active = heldRequests.incrementAndGet();
    try {
      if (active > maxHeldRequests) {
        return false;
      }
      boolean released = startupGate.await(startupHoldMillis, TimeUnit.MILLISECONDS);
      return released && startupSucceeded && trafficEnabled.getAsBoolean();
    } catch (InterruptedException ex) {
      Thread.currentThread().interrupt();
      return false;
    } finally {
      heldRequests.decrementAndGet();
    }
  }

  private boolean isBootstrapRequest(HttpServletRequest request) {
    if (bootstrapTokenBytes == null) {
      return false;
    }
    String header = request.getHeader(LOCAL_BOOTSTRAP_HEADER);
    if (header == null || header.isEmpty()) {
      return false;
    }
    return MessageDigest.isEqual(bootstrapTokenBytes, header.getBytes(StandardCharsets.UTF_8));
  }

  private boolean tryServeHealthProbe(HttpServletRequest request, HttpServletResponse response) throws IOException {
    String method = request.getMethod();
    boolean isHead = "HEAD".equalsIgnoreCase(method);
    if (!isHead && !"GET".equalsIgnoreCase(method)) {
      return false;
    }
    String rawPath = request.getRequestURI();
    boolean isPureLiveness = CANONICAL_LIVE_PATH.equals(rawPath);
    boolean isGatedLiveness = !isPureLiveness && GATED_LIVENESS_PATHS.contains(rawPath);
    boolean isReadiness = !isPureLiveness && !isGatedLiveness && READINESS_PATHS.contains(rawPath);
    if (!isPureLiveness && !isGatedLiveness && !isReadiness) {
      return false;
    }
    if (request.getQueryString() != null) {
      return false;
    }
    String authHeader = request.getHeader("Authorization");
    if (authHeader != null && !authHeader.isEmpty()) {
      return false;
    }
    if (isVirtualHostRequest(request.getHeader("Host"))) {
      return false;
    }

    response.setHeader("Cache-Control", "no-store");
    response.setContentType("text/plain; charset=utf-8");
    if (isPureLiveness) {
      response.setStatus(HttpServletResponse.SC_OK);
      if (!isHead) {
        response.getWriter().println("OK");
      }
      return true;
    }
    if (isGatedLiveness) {
      if (startupSucceeded || (startupHoldMillis <= 0L && readinessCheck.getAsBoolean())) {
        response.setStatus(HttpServletResponse.SC_OK);
        if (!isHead) {
          response.getWriter().println("OK");
        }
      } else {
        response.setStatus(HttpServletResponse.SC_SERVICE_UNAVAILABLE);
        if (!isHead) {
          response.getWriter().println("NOT READY");
        }
      }
      return true;
    }

    if (readinessCheck.getAsBoolean()) {
      response.setStatus(HttpServletResponse.SC_OK);
      if (!isHead) {
        response.getWriter().println("READY");
      }
    } else {
      response.setStatus(HttpServletResponse.SC_SERVICE_UNAVAILABLE);
      if (!isHead) {
        response.getWriter().println("NOT READY");
      }
    }
    return true;
  }

  private boolean isVirtualHostRequest(String hostHeader) {
    if (virtualHostDomains.length == 0 || hostHeader == null || hostHeader.isEmpty()) {
      return false;
    }
    String host;
    try {
      host = HostAndPort.fromString(hostHeader).getHost().toLowerCase(Locale.ROOT);
    } catch (IllegalArgumentException ex) {
      return false;
    }
    // Longest-match semantics aligned with VirtualHostStyleFilter: an exact match to any configured
    // domain is path-style even if another configured domain is a shorter parent suffix.
    String bestMatch = null;
    for (String domain : virtualHostDomains) {
      if (host.equals(domain)) {
        return false;
      }
      if (host.length() > domain.length() && host.endsWith("." + domain)) {
        if (bestMatch == null || domain.length() > bestMatch.length()) {
          bestMatch = domain;
        }
      }
    }
    return bestMatch != null;
  }

  private static void writeStartingResponse(HttpServletRequest request, HttpServletResponse response)
      throws IOException {
    response.setStatus(HttpServletResponse.SC_SERVICE_UNAVAILABLE);
    response.setHeader("Retry-After", "1");
    response.setHeader("Cache-Control", "no-store");
    response.setContentType("application/xml");
    if (!"HEAD".equalsIgnoreCase(request.getMethod())) {
      response.getWriter().write(SERVICE_UNAVAILABLE_XML);
    }
  }
}
