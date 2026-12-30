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
import com.google.common.net.InetAddresses;
import jakarta.annotation.Nullable;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Immutable CORS origin allowlist policy for the embedded {@code ozone local} S3 Gateway.
 *
 * <p>Supports three forms: loopback-only ({@code http}/{@code https} origins for
 * {@code localhost}, {@code 127.0.0.1}, and {@code [::1]} on any valid port), an explicit set
 * of exact {@code scheme://host[:port]} origins, or an explicit wildcard ({@code *}).
 */
public final class LocalS3CorsPolicy {

  public static final String WILDCARD = "*";

  private static final int MAX_PORT = 65_535;
  private static final int HTTP_DEFAULT_PORT = 80;
  private static final int HTTPS_DEFAULT_PORT = 443;
  private static final Pattern HOST_LABEL_PATTERN = Pattern.compile("^[A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?$");
  private static final Pattern PORT_PATTERN = Pattern.compile("^[1-9][0-9]{0,4}$");

  private static final LocalS3CorsPolicy LOOPBACK_ONLY =
      new LocalS3CorsPolicy(true, false, Collections.emptySet());

  private final boolean loopbackOnly;
  private final boolean wildcard;
  private final Set<String> allowedOrigins;

  private LocalS3CorsPolicy(boolean loopbackOnly, boolean wildcard, Set<String> allowedOrigins) {
    this.loopbackOnly = loopbackOnly;
    this.wildcard = wildcard;
    this.allowedOrigins = allowedOrigins;
  }

  /** Returns the default local CORS policy allowing exact {@code http}/{@code https} loopback origins. */
  public static LocalS3CorsPolicy loopbackOnly() {
    return LOOPBACK_ONLY;
  }

  /** Creates a policy from explicit configured origins (each a valid {@code scheme://host[:port]} or {@code *}). */
  public static LocalS3CorsPolicy ofOrigins(Collection<String> rawOrigins) {
    Objects.requireNonNull(rawOrigins, "rawOrigins");
    if (rawOrigins.isEmpty()) {
      throw new IllegalArgumentException("At least one CORS origin must be provided.");
    }
    boolean allowAll = false;
    Set<String> normalized = new LinkedHashSet<>();
    for (String raw : rawOrigins) {
      String canonical = validateAndNormalizeOrigin(raw);
      if (WILDCARD.equals(canonical)) {
        allowAll = true;
      } else {
        normalized.add(canonical);
      }
    }
    if (allowAll) {
      return new LocalS3CorsPolicy(false, true, Collections.singleton(WILDCARD));
    }
    return new LocalS3CorsPolicy(false, false, Collections.unmodifiableSet(normalized));
  }

  /**
   * Validates and normalizes a configured CORS origin string ({@code *} or {@code scheme://host[:port]}
   * with {@code http} or {@code https} and no path, query, fragment, or userinfo).
   */
  public static String validateAndNormalizeOrigin(String rawOrigin) {
    if (rawOrigin == null || rawOrigin.isEmpty()) {
      throw new IllegalArgumentException("CORS origin must not be empty.");
    }
    if (containsUnsafeChars(rawOrigin)) {
      throw new IllegalArgumentException("CORS origin must not contain whitespace or control characters.");
    }
    if (WILDCARD.equals(rawOrigin)) {
      return WILDCARD;
    }
    ParsedOrigin parsed = parseOriginStrict(rawOrigin);
    if (parsed == null) {
      throw new IllegalArgumentException("Invalid CORS origin '" + rawOrigin
          + "'. Expected http(s)://host[:port] (without path) or '*'.");
    }
    return parsed.canonical;
  }

  public boolean isLoopbackOnly() {
    return loopbackOnly;
  }

  public boolean isWildcard() {
    return wildcard;
  }

  public Set<String> getAllowedOrigins() {
    return allowedOrigins;
  }

  /**
   * Evaluates an incoming HTTP {@code Origin} header against this policy and returns the exact
   * {@code Access-Control-Allow-Origin} header value to emit ({@code *} or the validated request
   * origin), or {@code null} if the origin is not permitted.
   */
  @Nullable
  public String resolveAllowOrigin(@Nullable String requestOrigin) {
    if (requestOrigin == null || requestOrigin.isEmpty() || containsUnsafeChars(requestOrigin)) {
      return null;
    }
    if (wildcard) {
      return WILDCARD;
    }
    ParsedOrigin parsed = parseOriginStrict(requestOrigin);
    if (parsed == null) {
      return null;
    }
    if (loopbackOnly) {
      return isLoopbackHost(parsed.host) ? requestOrigin : null;
    }
    return allowedOrigins.contains(parsed.canonical) ? requestOrigin : null;
  }

  private static boolean isLoopbackHost(String lowerHost) {
    return "localhost".equals(lowerHost) || "127.0.0.1".equals(lowerHost) || "::1".equals(lowerHost);
  }

  private static boolean containsUnsafeChars(String value) {
    for (int i = 0; i < value.length(); i++) {
      char c = value.charAt(i);
      if (c <= 0x20 || c == 0x7F || Character.isWhitespace(c)) {
        return true;
      }
    }
    return false;
  }

  @Nullable
  private static ParsedOrigin parseOriginStrict(String origin) {
    int schemeSep = origin.indexOf("://");
    if (schemeSep <= 0) {
      return null;
    }
    String scheme = origin.substring(0, schemeSep).toLowerCase(Locale.ROOT);
    if (!"http".equals(scheme) && !"https".equals(scheme)) {
      return null;
    }
    String authority = origin.substring(schemeSep + 3);
    if (authority.isEmpty()
        || authority.indexOf('/') >= 0
        || authority.indexOf('?') >= 0
        || authority.indexOf('#') >= 0
        || authority.indexOf('@') >= 0
        || authority.indexOf('\\') >= 0) {
      return null;
    }
    HostAndPort hostAndPort;
    try {
      hostAndPort = HostAndPort.fromString(authority);
    } catch (IllegalArgumentException ex) {
      return null;
    }
    String host = hostAndPort.getHost();
    if (host.isEmpty()) {
      return null;
    }
    boolean isIpv6 = host.indexOf(':') >= 0;
    String lowerHost;
    if (isIpv6) {
      if (!authority.startsWith("[") || authority.indexOf(']') < 0 || !InetAddresses.isInetAddress(host)) {
        return null;
      }
      InetAddress parsedAddress = InetAddresses.forString(host);
      if (!(parsedAddress instanceof Inet6Address)) {
        return null;
      }
      lowerHost = InetAddresses.toAddrString(parsedAddress).toLowerCase(Locale.ROOT);
    } else {
      if (!isValidHostName(host)) {
        return null;
      }
      lowerHost = host.toLowerCase(Locale.ROOT);
    }
    int defaultPort = "https".equals(scheme) ? HTTPS_DEFAULT_PORT : HTTP_DEFAULT_PORT;
    int port = defaultPort;
    if (hostAndPort.hasPort()) {
      int portSep = authority.lastIndexOf(':');
      String rawPort = portSep >= 0 ? authority.substring(portSep + 1) : "";
      if (!PORT_PATTERN.matcher(rawPort).matches()) {
        return null;
      }
      port = hostAndPort.getPort();
      if (port < 1 || port > MAX_PORT) {
        return null;
      }
    }
    String formattedHost = isIpv6 ? "[" + lowerHost + "]" : lowerHost;
    String canonical = port == defaultPort
        ? scheme + "://" + formattedHost
        : scheme + "://" + formattedHost + ":" + port;
    return new ParsedOrigin(lowerHost, canonical);
  }

  private static boolean isValidHostName(String host) {
    if (host.startsWith(".") || host.endsWith(".")) {
      return false;
    }
    String[] labels = host.split("\\.", -1);
    for (String label : labels) {
      if (label.isEmpty() || !HOST_LABEL_PATTERN.matcher(label).matches()) {
        return false;
      }
    }
    return true;
  }

  private static final class ParsedOrigin {
    private final String host;
    private final String canonical;

    private ParsedOrigin(String host, String canonical) {
      this.host = host;
      this.canonical = canonical;
    }
  }
}
