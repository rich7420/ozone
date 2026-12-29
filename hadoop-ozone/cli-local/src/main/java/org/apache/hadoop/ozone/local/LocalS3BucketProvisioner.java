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

package org.apache.hadoop.ozone.local;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.URI;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.apache.hadoop.ozone.s3.Gateway;

/**
 * Provisions initial S3 buckets idempotently against the local S3 Gateway using AWS SigV4 over loopback HTTP.
 */
final class LocalS3BucketProvisioner implements LocalOzoneCluster.BucketProvisioner {

  private static final String EMPTY_PAYLOAD_SHA256 =
      "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
  private static final byte[] EMPTY_BODY = new byte[0];
  private static final byte[] FSO_CREATE_BUCKET_BODY =
      ("<CreateBucketConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
          + "<Bucket><Type>Directory</Type></Bucket></CreateBucketConfiguration>")
          .getBytes(StandardCharsets.UTF_8);
  private static final String EXPECTED_BUCKET_OWNER_HEADER = "x-amz-expected-bucket-owner";
  private static final int MAX_DRAIN_BYTES = 64 * 1024;
  private static final DateTimeFormatter AMZ_DATE_FORMAT =
      DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC);
  private static final DateTimeFormatter DATE_STAMP_FORMAT =
      DateTimeFormatter.ofPattern("yyyyMMdd").withZone(ZoneOffset.UTC);
  private static final char[] HEX_DIGITS = "0123456789abcdef".toCharArray();

  private final String accessKey;
  private final String secretKey;
  private final String region;
  private final String bootstrapToken;

  LocalS3BucketProvisioner(String accessKey, String secretKey, String region) {
    this(accessKey, secretKey, region, null);
  }

  LocalS3BucketProvisioner(String accessKey, String secretKey, String region, String bootstrapToken) {
    this.accessKey = accessKey;
    this.secretKey = secretKey;
    this.region = region;
    this.bootstrapToken = bootstrapToken;
  }

  @Override
  public void verifyS3GatewayReachable(InetSocketAddress s3Address, String displayHost, Duration timeout)
      throws IOException {
    if (timeout.isZero() || timeout.isNegative()) {
      throw new IOException("Timed out before verifying local S3 Gateway reachability.");
    }
    long startNanos = System.nanoTime();
    RequestTarget target = new RequestTarget(s3Address, displayHost, startNanos, timeout);
    int status = sendSignedRequest(target, "GET", "", null, EMPTY_BODY);
    ensureWithinDeadline(startNanos, timeout, "/");
    if (status != HttpURLConnection.HTTP_OK) {
      throw new IOException("Local S3 Gateway readiness probe (GET /) failed with HTTP " + status + ".");
    }
  }

  @Override
  public void ensureBucket(InetSocketAddress s3Address, String displayHost, String bucket, Duration timeout)
      throws IOException {
    ensureBucket(s3Address, displayHost, LocalOzoneClusterConfig.BucketSpec.parse(bucket), timeout);
  }

  @Override
  public void ensureBucket(InetSocketAddress s3Address, String displayHost,
      LocalOzoneClusterConfig.BucketSpec bucketSpec, Duration timeout) throws IOException {
    String bucket = bucketSpec.getName();
    if (timeout.isZero() || timeout.isNegative()) {
      throw new IOException("Timed out before provisioning S3 bucket '" + bucket + "'.");
    }
    long startNanos = System.nanoTime();
    RequestTarget target = new RequestTarget(s3Address, displayHost, startNanos, timeout);
    int headStatus = sendSignedRequest(target, "HEAD", bucket, accessKey, EMPTY_BODY);
    ensureWithinDeadline(startNanos, timeout, bucket);
    if (headStatus == HttpURLConnection.HTTP_OK) {
      return;
    }
    if (headStatus != HttpURLConnection.HTTP_NOT_FOUND) {
      throw new IOException("Failed to verify S3 bucket '" + bucket + "' owned by '" + accessKey
          + "': HTTP " + headStatus + ".");
    }

    byte[] putBody = bucketSpec.getLayout() == LocalOzoneClusterConfig.BucketLayoutMode.FSO
        ? FSO_CREATE_BUCKET_BODY : EMPTY_BODY;
    int putStatus = sendSignedRequest(target, "PUT", bucket, null, putBody);
    ensureWithinDeadline(startNanos, timeout, bucket);
    if (putStatus == HttpURLConnection.HTTP_OK) {
      return;
    }
    if (putStatus == HttpURLConnection.HTTP_CONFLICT) {
      // Confirm the bucket exists and is owned by our access key after a concurrent creation race.
      int verifyStatus = sendSignedRequest(target, "HEAD", bucket, accessKey, EMPTY_BODY);
      ensureWithinDeadline(startNanos, timeout, bucket);
      if (verifyStatus == HttpURLConnection.HTTP_OK) {
        return;
      }
      throw new IOException("S3 bucket '" + bucket + "' already exists (HTTP 409), "
          + "and ownership verification for '" + accessKey + "' failed with HTTP " + verifyStatus + ".");
    }
    throw new IOException("Failed to create S3 bucket '" + bucket + "': HTTP " + putStatus + ".");
  }

  private int sendSignedRequest(RequestTarget target, String method, String bucket,
      String expectedOwner, byte[] body) throws IOException {
    int timeoutMillis = remainingMillis(target.startNanos, target.timeout, bucket);
    String urlHost = resolveRequestHost(target.s3Address, target.displayHost);
    int port = target.s3Address.getPort();
    String hostHeader = port == 80 ? urlHost : urlHost + ":" + port;
    String canonicalUri = bucket.isEmpty() ? "/" : "/" + bucket;
    URL url = URI.create("http://" + urlHost + ":" + port + canonicalUri).toURL();

    PayloadSpec payload = resolvePayloadSpec(body);
    Instant now = Instant.now();
    String amzDate = AMZ_DATE_FORMAT.format(now);
    String dateStamp = DATE_STAMP_FORMAT.format(now);
    String authorization = buildAuthorizationHeader(method, canonicalUri, hostHeader, amzDate, dateStamp,
        expectedOwner, payload);

    HttpURLConnection connection = (HttpURLConnection) url.openConnection(Proxy.NO_PROXY);
    try {
      connection.setConnectTimeout(timeoutMillis);
      connection.setReadTimeout(timeoutMillis);
      connection.setInstanceFollowRedirects(false);
      connection.setRequestMethod(method);
      if (payload.contentType != null) {
        connection.setRequestProperty("Content-Type", payload.contentType);
      }
      connection.setRequestProperty("x-amz-content-sha256", payload.payloadHash);
      connection.setRequestProperty("x-amz-date", amzDate);
      if (expectedOwner != null) {
        connection.setRequestProperty(EXPECTED_BUCKET_OWNER_HEADER, expectedOwner);
      }
      if (bootstrapToken != null && !bootstrapToken.isEmpty()) {
        connection.setRequestProperty(Gateway.LOCAL_BOOTSTRAP_HEADER, bootstrapToken);
      }
      connection.setRequestProperty("Authorization", authorization);
      if ("PUT".equals(method)) {
        connection.setDoOutput(true);
        connection.setFixedLengthStreamingMode(body.length);
        try (OutputStream out = connection.getOutputStream()) {
          if (body.length > 0) {
            out.write(body);
          }
        }
      }
      int status = connection.getResponseCode();
      drainBounded(status >= 400 ? connection.getErrorStream() : connection.getInputStream(),
          target.startNanos, target.timeout, bucket);
      return status;
    } finally {
      connection.disconnect();
    }
  }

  private static PayloadSpec resolvePayloadSpec(byte[] body) throws IOException {
    if (body.length == 0) {
      return new PayloadSpec(null, EMPTY_PAYLOAD_SHA256);
    }
    try {
      return new PayloadSpec("application/xml", hex(sha256(body)));
    } catch (GeneralSecurityException ex) {
      throw new IOException("Failed to hash local S3 request payload.", ex);
    }
  }

  String buildAuthorizationHeader(String method, String canonicalUri, String hostHeader,
      String amzDate, String dateStamp, String expectedOwner) throws IOException {
    return buildAuthorizationHeader(method, canonicalUri, hostHeader, amzDate, dateStamp,
        expectedOwner, new PayloadSpec(null, EMPTY_PAYLOAD_SHA256));
  }

  private String buildAuthorizationHeader(String method, String canonicalUri, String hostHeader,
      String amzDate, String dateStamp, String expectedOwner, PayloadSpec payload)
      throws IOException {
    Map<String, String> headers = new TreeMap<>();
    if (payload.contentType != null) {
      headers.put("content-type", payload.contentType);
    }
    headers.put("host", hostHeader);
    headers.put("x-amz-content-sha256", payload.payloadHash);
    headers.put("x-amz-date", amzDate);
    if (expectedOwner != null) {
      headers.put(EXPECTED_BUCKET_OWNER_HEADER, expectedOwner);
    }
    StringBuilder canonicalHeaders = new StringBuilder();
    StringBuilder signedHeaders = new StringBuilder();
    for (Map.Entry<String, String> entry : headers.entrySet()) {
      canonicalHeaders.append(entry.getKey()).append(':').append(entry.getValue()).append('\n');
      if (signedHeaders.length() > 0) {
        signedHeaders.append(';');
      }
      signedHeaders.append(entry.getKey());
    }

    String canonicalRequest = method + "\n"
        + canonicalUri + "\n"
        + "\n"
        + canonicalHeaders + "\n"
        + signedHeaders + "\n"
        + payload.payloadHash;

    String credentialScope = dateStamp + "/" + region + "/s3/aws4_request";
    try {
      String stringToSign = "AWS4-HMAC-SHA256\n"
          + amzDate + "\n"
          + credentialScope + "\n"
          + hex(sha256(canonicalRequest.getBytes(StandardCharsets.UTF_8)));

      byte[] signingKey = deriveSigningKey(secretKey, dateStamp, region, "s3");
      String signature = hex(hmacSha256(signingKey, stringToSign));
      return "AWS4-HMAC-SHA256 Credential=" + accessKey + "/" + credentialScope
          + ", SignedHeaders=" + signedHeaders
          + ", Signature=" + signature;
    } catch (GeneralSecurityException ex) {
      throw new IOException("Failed to sign local S3 request.", ex);
    }
  }

  static String resolveRequestHost(InetSocketAddress bound, String displayHost) throws IOException {
    InetAddress boundAddress = bound.getAddress();
    if (displayHost != null && !displayHost.isEmpty()
        && !LocalOzoneClusterConfig.WILDCARD_HOST.equals(displayHost)
        && !"::".equals(displayHost)
        && resolvesToCompatibleAddress(displayHost, boundAddress)) {
      return formatDisplayHostForUrl(displayHost);
    }
    return formatUrlHost(resolveTargetAddress(bound));
  }

  private static boolean resolvesToCompatibleAddress(String host, InetAddress boundAddress) {
    if (boundAddress == null) {
      return true;
    }
    try {
      for (InetAddress candidate : InetAddress.getAllByName(host)) {
        if (boundAddress.isAnyLocalAddress()) {
          if (candidate.isLoopbackAddress()
              && (boundAddress instanceof Inet6Address) == (candidate instanceof Inet6Address)) {
            return true;
          }
        } else if (boundAddress.equals(candidate)) {
          return true;
        }
      }
      return false;
    } catch (IOException ex) {
      return false;
    }
  }

  private static String formatDisplayHostForUrl(String host) {
    if (host.indexOf(':') >= 0 && !host.startsWith("[")) {
      return "[" + host + "]";
    }
    return host;
  }

  static InetAddress resolveTargetAddress(InetSocketAddress bound) throws IOException {
    InetAddress address = bound.getAddress();
    if (address == null) {
      return InetAddress.getByName(bound.getHostString());
    }
    if (address.isAnyLocalAddress()) {
      if (address instanceof Inet6Address) {
        return InetAddress.getByName("::1");
      }
      return InetAddress.getByAddress(new byte[] {127, 0, 0, 1});
    }
    return address;
  }

  static String formatUrlHost(InetAddress address) {
    String host = address.getHostAddress();
    if (address instanceof Inet6Address) {
      int scopeIndex = host.indexOf('%');
      if (scopeIndex >= 0) {
        host = host.substring(0, scopeIndex);
      }
      return "[" + host + "]";
    }
    return host;
  }

  private static void ensureWithinDeadline(long startNanos, Duration timeout, String bucket) throws IOException {
    Duration remaining = LocalOzoneCluster.remainingTimeout(startNanos, timeout);
    if (remaining.isZero() || remaining.isNegative()) {
      throw new IOException("Timed out provisioning S3 bucket '" + bucket + "'.");
    }
  }

  private static int remainingMillis(long startNanos, Duration timeout, String bucket) throws IOException {
    Duration remaining = LocalOzoneCluster.remainingTimeout(startNanos, timeout);
    if (remaining.isZero() || remaining.isNegative()) {
      throw new IOException("Timed out provisioning S3 bucket '" + bucket + "'.");
    }
    long millis = Math.max(1L, TimeUnit.MILLISECONDS.convert(remaining));
    return (int) Math.min(Integer.MAX_VALUE, millis);
  }

  private static byte[] sha256(byte[] input) throws GeneralSecurityException {
    return MessageDigest.getInstance("SHA-256").digest(input);
  }

  private static byte[] hmacSha256(byte[] key, String data) throws GeneralSecurityException {
    Mac mac = Mac.getInstance("HmacSHA256");
    mac.init(new SecretKeySpec(key, "HmacSHA256"));
    return mac.doFinal(data.getBytes(StandardCharsets.UTF_8));
  }

  private static byte[] deriveSigningKey(String secret, String dateStamp, String regionName, String service)
      throws GeneralSecurityException {
    byte[] kSecret = ("AWS4" + secret).getBytes(StandardCharsets.UTF_8);
    byte[] kDate = hmacSha256(kSecret, dateStamp);
    byte[] kRegion = hmacSha256(kDate, regionName);
    byte[] kService = hmacSha256(kRegion, service);
    return hmacSha256(kService, "aws4_request");
  }

  private static String hex(byte[] bytes) {
    char[] chars = new char[bytes.length * 2];
    for (int i = 0; i < bytes.length; i++) {
      int value = bytes[i] & 0xFF;
      chars[i * 2] = HEX_DIGITS[value >>> 4];
      chars[i * 2 + 1] = HEX_DIGITS[value & 0x0F];
    }
    return new String(chars);
  }

  private static void drainBounded(InputStream stream, long startNanos, Duration timeout, String bucket)
      throws IOException {
    if (stream == null) {
      return;
    }
    byte[] buffer = new byte[1024];
    int totalRead = 0;
    try (InputStream in = stream) {
      while (totalRead < MAX_DRAIN_BYTES) {
        ensureWithinDeadline(startNanos, timeout, bucket);
        int read = in.read(buffer, 0, Math.min(buffer.length, MAX_DRAIN_BYTES - totalRead));
        if (read < 0) {
          return;
        }
        totalRead += read;
      }
    }
  }

  private record RequestTarget(InetSocketAddress s3Address, String displayHost, long startNanos, Duration timeout) { }

  private record PayloadSpec(String contentType, String payloadHash) { }
}
