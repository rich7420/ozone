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

import jakarta.annotation.Nullable;
import java.io.IOException;
import java.io.PrintWriter;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Enumeration;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;
import javax.servlet.Filter;
import javax.servlet.FilterChain;
import javax.servlet.FilterConfig;
import javax.servlet.ServletException;
import javax.servlet.ServletOutputStream;
import javax.servlet.ServletRequest;
import javax.servlet.ServletResponse;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import javax.servlet.http.HttpServletResponseWrapper;

/**
 * Browser CORS preflight and response-header filter installed only when {@link Gateway} runs
 * embedded inside {@code ozone local}.
 *
 * <p>Preflight {@code OPTIONS} requests carrying both {@code Origin} and
 * {@code Access-Control-Request-Method} are answered directly before Jersey's
 * {@link AuthorizationFilter} so browsers using presigned URLs or the AWS JS SDK v3 can upload
 * and read objects without failing preflight authentication. All non-preflight requests continue
 * through the normal authentication and S3 endpoint chain, with CORS headers attached to both
 * successful and error responses for allowed origins.
 */
final class LocalS3CorsFilter implements Filter {

  static final String HEADER_ORIGIN = "Origin";
  static final String HEADER_VARY = "Vary";
  static final String HEADER_REQUEST_METHOD = "Access-Control-Request-Method";
  static final String HEADER_REQUEST_HEADERS = "Access-Control-Request-Headers";
  static final String HEADER_ALLOW_ORIGIN = "Access-Control-Allow-Origin";
  static final String HEADER_ALLOW_METHODS = "Access-Control-Allow-Methods";
  static final String HEADER_ALLOW_HEADERS = "Access-Control-Allow-Headers";
  static final String HEADER_EXPOSE_HEADERS = "Access-Control-Expose-Headers";
  static final String HEADER_MAX_AGE = "Access-Control-Max-Age";

  static final String ALLOWED_METHODS_HEADER = "GET, HEAD, PUT, POST, DELETE";
  static final String MAX_AGE_SECONDS = "3600";
  static final String EXPOSED_HEADERS = String.join(", ",
      "ETag",
      "Content-Range",
      "Accept-Ranges",
      "Content-Length",
      "Content-Type",
      "Last-Modified",
      "x-amz-request-id",
      "x-amz-id-2",
      "x-amz-version-id",
      "x-amz-delete-marker",
      "x-amz-checksum-crc32",
      "x-amz-checksum-crc32c",
      "x-amz-checksum-sha1",
      "x-amz-checksum-sha256");

  private static final String DEFAULT_ALLOWED_HEADERS = String.join(", ",
      "Authorization",
      "Content-Type",
      "Content-MD5",
      "Content-Length",
      "Range",
      "If-Match",
      "If-None-Match",
      "If-Modified-Since",
      "If-Unmodified-Since",
      "Cache-Control",
      "Content-Disposition",
      "Content-Encoding",
      "Content-Language",
      "Expires",
      "x-amz-acl",
      "x-amz-checksum-algorithm",
      "x-amz-checksum-crc32",
      "x-amz-checksum-crc32c",
      "x-amz-checksum-sha1",
      "x-amz-checksum-sha256",
      "x-amz-content-sha256",
      "x-amz-copy-source",
      "x-amz-copy-source-range",
      "x-amz-date",
      "x-amz-decoded-content-length",
      "x-amz-expected-bucket-owner",
      "x-amz-sdk-checksum-algorithm",
      "x-amz-security-token",
      "x-amz-server-side-encryption",
      "x-amz-storage-class",
      "x-amz-tagging",
      "x-amz-user-agent",
      "amz-sdk-invocation-id",
      "amz-sdk-request");

  private static final Set<String> ALLOWED_METHODS = Set.of("GET", "HEAD", "PUT", "POST", "DELETE");
  private static final Pattern HEADER_TOKEN_PATTERN = Pattern.compile("^[A-Za-z0-9!#$%&'*+.^_`|~-]+$");
  private static final int MAX_REQUEST_HEADERS_TOTAL_LENGTH = 8192;

  private final LocalS3CorsPolicy policy;

  LocalS3CorsFilter(LocalS3CorsPolicy policy) {
    this.policy = Objects.requireNonNull(policy, "policy");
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
    String origin = httpRequest.getHeader(HEADER_ORIGIN);
    if (origin == null || origin.isEmpty()) {
      // Preserve HTTP cache correctness per WHATWG Fetch: dynamic origin policies must emit Vary: Origin
      // even when Origin is absent, while wildcard policies emit '*' consistently without Vary: Origin.
      String allowOrigin = policy.isWildcard() ? LocalS3CorsPolicy.WILDCARD : null;
      boolean addVaryOrigin = !policy.isWildcard();
      CorsHttpServletResponseWrapper wrapped =
          new CorsHttpServletResponseWrapper(httpResponse, allowOrigin, addVaryOrigin);
      try {
        chain.doFilter(httpRequest, wrapped);
      } finally {
        if (!wrapped.isCommitted()) {
          wrapped.ensureCorsHeaders();
        }
      }
      return;
    }

    String requestMethod = httpRequest.getHeader(HEADER_REQUEST_METHOD);
    if ("OPTIONS".equalsIgnoreCase(httpRequest.getMethod()) && requestMethod != null) {
      handlePreflight(httpRequest, httpResponse, origin, requestMethod);
      return;
    }

    String allowOrigin = policy.resolveAllowOrigin(origin);
    boolean addVaryOrigin = !policy.isWildcard();
    CorsHttpServletResponseWrapper wrapped =
        new CorsHttpServletResponseWrapper(httpResponse, allowOrigin, addVaryOrigin);
    try {
      chain.doFilter(httpRequest, wrapped);
    } finally {
      if (!wrapped.isCommitted()) {
        wrapped.ensureCorsHeaders();
      }
    }
  }

  @Override
  public void destroy() {
  }

  private void handlePreflight(HttpServletRequest request, HttpServletResponse response,
      String origin, String requestMethod) {
    appendVaryToken(response, HEADER_ORIGIN);
    appendVaryToken(response, HEADER_REQUEST_METHOD);
    appendVaryToken(response, HEADER_REQUEST_HEADERS);

    String allowOrigin = policy.resolveAllowOrigin(origin);
    String normalizedMethod = requestMethod.trim().toUpperCase(Locale.ROOT);
    if (allowOrigin == null || !ALLOWED_METHODS.contains(normalizedMethod)) {
      response.setStatus(HttpServletResponse.SC_FORBIDDEN);
      return;
    }

    String allowHeaders = resolveAllowedHeaders(request);
    if (allowHeaders == null) {
      response.setStatus(HttpServletResponse.SC_BAD_REQUEST);
      return;
    }

    response.setHeader(HEADER_ALLOW_ORIGIN, allowOrigin);
    response.setHeader(HEADER_ALLOW_METHODS, ALLOWED_METHODS_HEADER);
    response.setHeader(HEADER_ALLOW_HEADERS, allowHeaders);
    response.setHeader(HEADER_MAX_AGE, MAX_AGE_SECONDS);
    response.setStatus(HttpServletResponse.SC_NO_CONTENT);
  }

  @Nullable
  private static String resolveAllowedHeaders(HttpServletRequest request) {
    Enumeration<String> headerValues = request.getHeaders(HEADER_REQUEST_HEADERS);
    if (headerValues == null || !headerValues.hasMoreElements()) {
      return DEFAULT_ALLOWED_HEADERS;
    }
    List<String> validated = new ArrayList<>();
    int totalLength = 0;
    boolean sawNonBlank = false;
    while (headerValues.hasMoreElements()) {
      String rawLine = headerValues.nextElement();
      if (rawLine == null) {
        continue;
      }
      totalLength += rawLine.length();
      if (totalLength > MAX_REQUEST_HEADERS_TOTAL_LENGTH) {
        return null;
      }
      String trimmedLine = rawLine.trim();
      if (trimmedLine.isEmpty()) {
        continue;
      }
      sawNonBlank = true;
      for (String token : trimmedLine.split(",", -1)) {
        String headerName = token.trim();
        if (headerName.isEmpty() || !HEADER_TOKEN_PATTERN.matcher(headerName).matches()) {
          return null;
        }
        validated.add(headerName);
      }
    }
    return sawNonBlank ? String.join(", ", validated) : DEFAULT_ALLOWED_HEADERS;
  }

  static void appendVaryToken(HttpServletResponse response, String token) {
    Collection<String> existing = response.getHeaders(HEADER_VARY);
    if (existing != null) {
      for (String headerLine : existing) {
        if (headerLine == null) {
          continue;
        }
        for (String part : headerLine.split(",")) {
          if (token.equalsIgnoreCase(part.trim())) {
            return;
          }
        }
      }
    }
    response.addHeader(HEADER_VARY, token);
  }

  /**
   * Ensures CORS headers survive servlet {@code reset()} and {@code sendError()} transitions so
   * browsers receive consistent headers on both success and S3 error responses.
   */
  private static final class CorsHttpServletResponseWrapper extends HttpServletResponseWrapper {

    private final @Nullable String allowOrigin;
    private final boolean addVaryOrigin;

    private CorsHttpServletResponseWrapper(HttpServletResponse response,
        @Nullable String allowOrigin, boolean addVaryOrigin) {
      super(response);
      this.allowOrigin = allowOrigin;
      this.addVaryOrigin = addVaryOrigin;
      ensureCorsHeaders();
    }

    void ensureCorsHeaders() {
      if (allowOrigin != null) {
        setHeader(HEADER_ALLOW_ORIGIN, allowOrigin);
        setHeader(HEADER_EXPOSE_HEADERS, EXPOSED_HEADERS);
      }
      if (addVaryOrigin) {
        appendVaryToken(this, HEADER_ORIGIN);
      }
    }

    @Override
    public void reset() {
      super.reset();
      ensureCorsHeaders();
    }

    @Override
    public void sendError(int sc) throws IOException {
      ensureCorsHeaders();
      super.sendError(sc);
    }

    @Override
    public void sendError(int sc, String msg) throws IOException {
      ensureCorsHeaders();
      super.sendError(sc, msg);
    }

    @Override
    public void setStatus(int sc) {
      ensureCorsHeaders();
      super.setStatus(sc);
    }

    @Override
    public ServletOutputStream getOutputStream() throws IOException {
      ensureCorsHeaders();
      return super.getOutputStream();
    }

    @Override
    public PrintWriter getWriter() throws IOException {
      ensureCorsHeaders();
      return super.getWriter();
    }

    @Override
    public void flushBuffer() throws IOException {
      ensureCorsHeaders();
      super.flushBuffer();
    }
  }
}
