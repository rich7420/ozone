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
import java.util.Arrays;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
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

/**
 * Headless single-port liveness, readiness, and startup-gate filter installed only when
 * {@link Gateway} runs embedded inside {@code ozone local}.
 *
 * <p>Only unsigned, query-less, path-style {@code GET}/{@code HEAD} requests targeting
 * {@code /-/live}, {@code /-/ready}, {@code /health/live}, {@code /health/ready},
 * {@code /minio/health/live}, or {@code /minio/health/ready} are intercepted. Signed requests,
 * presigned URLs, virtual-host-style requests, and non-GET/HEAD methods always pass through
 * to the S3 API so buckets named {@code health} or {@code minio} remain accessible.
 */
final class LocalS3HealthFilter implements Filter {

  static final String CANONICAL_READY_PATH = "/-/ready";
  static final String CANONICAL_LIVE_PATH = "/-/live";

  private static final Set<String> LIVENESS_PATHS = Set.of(
      CANONICAL_LIVE_PATH, "/health/live", "/minio/health/live");
  private static final Set<String> READINESS_PATHS = Set.of(
      CANONICAL_READY_PATH, "/health/ready", "/minio/health/ready");
  private static final String SERVICE_UNAVAILABLE_XML =
      "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
          + "<Error><Code>ServiceUnavailable</Code>"
          + "<Message>Local S3 Gateway is starting up.</Message></Error>";

  private final BooleanSupplier trafficEnabled;
  private final BooleanSupplier readinessCheck;
  private final String[] virtualHostDomains;

  LocalS3HealthFilter(ConfigurationSource conf, BooleanSupplier trafficEnabled, BooleanSupplier readinessCheck) {
    this.trafficEnabled = Objects.requireNonNull(trafficEnabled, "trafficEnabled");
    this.readinessCheck = Objects.requireNonNull(readinessCheck, "readinessCheck");
    String[] rawDomains = conf.getTrimmedStrings(S3GatewayConfigKeys.OZONE_S3G_DOMAIN_NAME);
    this.virtualHostDomains = rawDomains == null ? new String[0]
        : Arrays.stream(rawDomains)
            .filter(d -> d != null && !d.isEmpty())
            .map(d -> d.toLowerCase(Locale.ROOT))
            .toArray(String[]::new);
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
    if (!trafficEnabled.getAsBoolean()) {
      writeStartingResponse(httpRequest, httpResponse);
      return;
    }
    chain.doFilter(request, response);
  }

  @Override
  public void destroy() {
  }

  private boolean tryServeHealthProbe(HttpServletRequest request, HttpServletResponse response) throws IOException {
    String method = request.getMethod();
    boolean isHead = "HEAD".equalsIgnoreCase(method);
    if (!isHead && !"GET".equalsIgnoreCase(method)) {
      return false;
    }
    String rawPath = request.getRequestURI();
    boolean isLiveness = LIVENESS_PATHS.contains(rawPath);
    boolean isReadiness = !isLiveness && READINESS_PATHS.contains(rawPath);
    if (!isLiveness && !isReadiness) {
      return false;
    }
    String queryString = request.getQueryString();
    if (queryString != null && !queryString.isEmpty()) {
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
    if (isLiveness) {
      response.setStatus(HttpServletResponse.SC_OK);
      if (!isHead) {
        response.getWriter().println("OK");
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
    for (String domain : virtualHostDomains) {
      if (host.length() > domain.length() && host.endsWith("." + domain)) {
        return true;
      }
    }
    return false;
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
