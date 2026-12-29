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
import java.util.concurrent.TimeUnit;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/**
 * Provisions initial S3 buckets idempotently against the local S3 Gateway using AWS SigV4 over loopback HTTP.
 */
final class LocalS3BucketProvisioner implements LocalOzoneCluster.BucketProvisioner {

  private static final String EMPTY_PAYLOAD_SHA256 =
      "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
  private static final String SIGNED_HEADERS = "host;x-amz-content-sha256;x-amz-date";
  private static final DateTimeFormatter AMZ_DATE_FORMAT =
      DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC);
  private static final DateTimeFormatter DATE_STAMP_FORMAT =
      DateTimeFormatter.ofPattern("yyyyMMdd").withZone(ZoneOffset.UTC);
  private static final char[] HEX_DIGITS = "0123456789abcdef".toCharArray();

  private final String accessKey;
  private final String secretKey;
  private final String region;

  LocalS3BucketProvisioner(String accessKey, String secretKey, String region) {
    this.accessKey = accessKey;
    this.secretKey = secretKey;
    this.region = region;
  }

  @Override
  public void ensureBucket(InetSocketAddress s3Address, String bucket, Duration timeout) throws IOException {
    if (timeout.isZero() || timeout.isNegative()) {
      throw new IOException("Timed out before provisioning S3 bucket '" + bucket + "'.");
    }
    long startNanos = System.nanoTime();
    int headStatus = sendSignedRequest(s3Address, "HEAD", bucket, remainingMillis(startNanos, timeout, bucket));
    if (headStatus == HttpURLConnection.HTTP_OK) {
      return;
    }
    if (headStatus != HttpURLConnection.HTTP_NOT_FOUND) {
      throw new IOException("Failed to check S3 bucket '" + bucket + "': HTTP " + headStatus + ".");
    }

    int putStatus = sendSignedRequest(s3Address, "PUT", bucket, remainingMillis(startNanos, timeout, bucket));
    if (putStatus == HttpURLConnection.HTTP_OK) {
      return;
    }
    if (putStatus == HttpURLConnection.HTTP_CONFLICT) {
      // Confirm the bucket exists and is accessible under our credentials after a concurrent creation race.
      int verifyStatus = sendSignedRequest(s3Address, "HEAD", bucket, remainingMillis(startNanos, timeout, bucket));
      if (verifyStatus == HttpURLConnection.HTTP_OK) {
        return;
      }
    }
    throw new IOException("Failed to create S3 bucket '" + bucket + "': HTTP " + putStatus + ".");
  }

  private int sendSignedRequest(InetSocketAddress s3Address, String method, String bucket, int timeoutMillis)
      throws IOException {
    String urlHost = formatUrlHost(resolveTargetAddress(s3Address));
    int port = s3Address.getPort();
    String hostHeader = port == 80 ? urlHost : urlHost + ":" + port;
    String canonicalUri = "/" + bucket;
    URL url = URI.create("http://" + urlHost + ":" + port + canonicalUri).toURL();

    Instant now = Instant.now();
    String amzDate = AMZ_DATE_FORMAT.format(now);
    String dateStamp = DATE_STAMP_FORMAT.format(now);
    String authorization = buildAuthorizationHeader(method, canonicalUri, hostHeader, amzDate, dateStamp);

    HttpURLConnection connection = (HttpURLConnection) url.openConnection(Proxy.NO_PROXY);
    try {
      connection.setConnectTimeout(timeoutMillis);
      connection.setReadTimeout(timeoutMillis);
      connection.setInstanceFollowRedirects(false);
      connection.setRequestMethod(method);
      connection.setRequestProperty("x-amz-content-sha256", EMPTY_PAYLOAD_SHA256);
      connection.setRequestProperty("x-amz-date", amzDate);
      connection.setRequestProperty("Authorization", authorization);
      if ("PUT".equals(method)) {
        connection.setDoOutput(true);
        connection.setFixedLengthStreamingMode(0);
        connection.getOutputStream().close();
      }
      int status = connection.getResponseCode();
      drainQuietly(status >= 400 ? connection.getErrorStream() : connection.getInputStream());
      return status;
    } finally {
      connection.disconnect();
    }
  }

  String buildAuthorizationHeader(String method, String canonicalUri, String hostHeader,
      String amzDate, String dateStamp) throws IOException {
    String canonicalHeaders = "host:" + hostHeader + "\n"
        + "x-amz-content-sha256:" + EMPTY_PAYLOAD_SHA256 + "\n"
        + "x-amz-date:" + amzDate + "\n";
    String canonicalRequest = method + "\n"
        + canonicalUri + "\n"
        + "\n"
        + canonicalHeaders + "\n"
        + SIGNED_HEADERS + "\n"
        + EMPTY_PAYLOAD_SHA256;

    String credentialScope = dateStamp + "/" + region + "/s3/aws4_request";
    try {
      String stringToSign = "AWS4-HMAC-SHA256\n"
          + amzDate + "\n"
          + credentialScope + "\n"
          + hex(sha256(canonicalRequest.getBytes(StandardCharsets.UTF_8)));

      byte[] signingKey = deriveSigningKey(secretKey, dateStamp, region, "s3");
      String signature = hex(hmacSha256(signingKey, stringToSign));
      return "AWS4-HMAC-SHA256 Credential=" + accessKey + "/" + credentialScope
          + ", SignedHeaders=" + SIGNED_HEADERS
          + ", Signature=" + signature;
    } catch (GeneralSecurityException ex) {
      throw new IOException("Failed to sign local S3 request.", ex);
    }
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

  private static void drainQuietly(InputStream stream) {
    if (stream == null) {
      return;
    }
    try (InputStream in = stream) {
      in.transferTo(OutputStream.nullOutputStream());
    } catch (IOException ignored) {
      // Ignore cleanup errors after status code has been read.
    }
  }
}
