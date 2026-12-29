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

package org.apache.hadoop.ozone.s3.signature;

import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INVALID_URI;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.S3_AUTHINFO_CREATION_ERROR;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.newError;
import static org.apache.hadoop.ozone.s3.util.S3Consts.X_AMZ_CONTENT_SHA256;

import com.google.common.annotations.VisibleForTesting;
import java.io.ByteArrayOutputStream;
import java.io.UnsupportedEncodingException;
import java.net.URI;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.AbstractMap.SimpleImmutableEntry;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import javax.ws.rs.container.ContainerRequestContext;
import javax.ws.rs.core.MultivaluedMap;
import javax.ws.rs.core.UriInfo;
import org.apache.commons.codec.binary.Hex;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.ozone.s3.exception.OS3Exception;
import org.apache.hadoop.ozone.s3.signature.AWSSignatureProcessor.LowerCaseKeyStringMap;
import org.apache.hadoop.ozone.s3.util.S3Utils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Stateless utility to create stringToSign, the base of the signature.
 */
public final class StringToSignProducer {

  public static final String X_AMAZ_DATE = "x-amz-date";
  private static final Logger LOG =
      LoggerFactory.getLogger(StringToSignProducer.class);
  private static final Charset UTF_8 = StandardCharsets.UTF_8;
  private static final String NEWLINE = "\n";
  public static final String HOST = "host";

  private static final char[] UPPER_HEX = "0123456789ABCDEF".toCharArray();
  private static final String[] URL_ENCODE_SEARCH_CHARS = new String[] {"+", "*", "%7E"};
  private static final String[] URL_ENCODE_REPLACE_CHARS = new String[] {"%20", "%2A", "~"};
  public static final DateTimeFormatter TIME_FORMATTER =
      DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'")
          .withZone(ZoneOffset.UTC);

  private static final ThreadLocal<MessageDigest> SHA256 = ThreadLocal.withInitial(() -> {
    try {
      return MessageDigest.getInstance("SHA-256");
    } catch (NoSuchAlgorithmException e) {
      throw new RuntimeException(e);
    }
  });

  private static final Comparator<Map.Entry<String, String>> QUERY_ENTRY_COMPARATOR =
      Comparator.<Map.Entry<String, String>, String>comparing(Map.Entry::getKey)
          .thenComparing(Map.Entry::getValue);

  private StringToSignProducer() {
  }

  public static String createSignatureBase(
      SignatureInfo signatureInfo,
      ContainerRequestContext context
  ) throws Exception {
    List<Map.Entry<String, String>> queryParams;
    try {
      queryParams = extractQueryParameters(context);
    } catch (IllegalArgumentException e) {
      throw newError(INVALID_URI, signatureInfo.getUnfilteredURI());
    }
    return createSignatureBase(signatureInfo,
        context.getMethod(),
        LowerCaseKeyStringMap.fromHeaderMap(context.getHeaders()),
        queryParams);
  }

  @VisibleForTesting
  public static String createSignatureBase(
      SignatureInfo signatureInfo,
      String method,
      LowerCaseKeyStringMap headers,
      Map<String, String> queryParams
  ) throws Exception {
    return createSignatureBase(signatureInfo, method, headers, toEntryList(queryParams));
  }

  private static String createSignatureBase(
      SignatureInfo signatureInfo,
      String method,
      LowerCaseKeyStringMap headers,
      List<Map.Entry<String, String>> queryParams
  ) throws Exception {
    StringBuilder strToSign = new StringBuilder();
    // Construct String to sign in below format.
    // StringToSign =
    //    Algorithm + \n +
    //    RequestDateTime + \n +
    //    CredentialScope + \n +
    //    HashedCanonicalRequest
    String credentialScope = signatureInfo.getCredentialScope();

    // If the absolute path is empty, use a forward slash (/)
    String uri = signatureInfo.getUnfilteredURI();
    uri = StringUtils.isNotEmpty(uri) ? uri : "/";
    strToSign.append(signatureInfo.getAlgorithm()).append(NEWLINE);
    if (signatureInfo.getDateTime() == null) {
      LOG.error("DateTime Header not found.");
      throw newError(S3_AUTHINFO_CREATION_ERROR);
    }
    strToSign.append(signatureInfo.getDateTime()).append(NEWLINE)
        .append(credentialScope).append(NEWLINE);

    String canonicalUri = signatureInfo.isRawUnfilteredURI()
        ? canonicalizeRawUri(uri)
        : canonicalizeDecodedUri(uri);
    String canonicalRequest = buildCanonicalRequestWithCanonicalUri(
        method,
        canonicalUri,
        signatureInfo.getSignedHeaders(),
        headers,
        queryParams,
        signatureInfo.getPayloadHash());
    strToSign.append(hash(canonicalRequest));
    return strToSign.toString();
  }

  public static Map<String, String> fromMultiValueToSingleValueMap(
      MultivaluedMap<String, String> queryParameters
  ) {
    Map<String, String> result = new HashMap<>();
    for (String key : queryParameters.keySet()) {
      result.put(key, queryParameters.getFirst(key));
    }
    return result;
  }

  static List<Map.Entry<String, String>> extractQueryParameters(ContainerRequestContext context) {
    UriInfo uriInfo = context.getUriInfo();
    if (uriInfo == null) {
      return Collections.emptyList();
    }
    URI requestUri = uriInfo.getRequestUri();
    String rawQuery = requestUri != null ? requestUri.getRawQuery() : null;
    if (rawQuery != null) {
      return parseRawQueryParameters(rawQuery);
    }
    return fromMultiValuedMap(uriInfo.getQueryParameters());
  }

  static List<Map.Entry<String, String>> fromMultiValuedMap(MultivaluedMap<String, String> queryParameters) {
    if (queryParameters == null || queryParameters.isEmpty()) {
      return Collections.emptyList();
    }
    List<Map.Entry<String, String>> result = new ArrayList<>();
    for (Map.Entry<String, List<String>> entry : queryParameters.entrySet()) {
      String key = entry.getKey();
      List<String> values = entry.getValue();
      if (values == null || values.isEmpty()) {
        result.add(new SimpleImmutableEntry<>(key, ""));
      } else {
        for (String value : values) {
          result.add(new SimpleImmutableEntry<>(key, value == null ? "" : value));
        }
      }
    }
    return result;
  }

  /**
   * Parses a raw RFC 3986 query string into ordered {@code (name, value)} pairs,
   * preserving duplicates and percent-decoding each component exactly once.
   */
  public static List<Map.Entry<String, String>> parseRawQueryParameters(String rawQuery) {
    if (rawQuery == null || rawQuery.isEmpty()) {
      return Collections.emptyList();
    }
    List<Map.Entry<String, String>> result = new ArrayList<>();
    int start = 0;
    int len = rawQuery.length();
    while (start <= len) {
      int amp = rawQuery.indexOf('&', start);
      int end = amp < 0 ? len : amp;
      if (end > start) {
        String pair = rawQuery.substring(start, end);
        int eq = pair.indexOf('=');
        String rawName = eq < 0 ? pair : pair.substring(0, eq);
        String rawValue = eq < 0 ? "" : pair.substring(eq + 1);
        result.add(new SimpleImmutableEntry<>(percentDecode(rawName), percentDecode(rawValue)));
      }
      if (amp < 0) {
        break;
      }
      start = amp + 1;
    }
    return result;
  }

  static String percentDecode(String raw) {
    if (raw == null || (raw.indexOf('%') < 0 && raw.indexOf('+') < 0)) {
      return raw;
    }
    ByteArrayOutputStream out = new ByteArrayOutputStream(raw.length());
    int len = raw.length();
    int i = 0;
    while (i < len) {
      char c = raw.charAt(i);
      if (c == '+') {
        // Match application/x-www-form-urlencoded (and JAX-RS @QueryParam) so
        // signed query values always match what S3/STS endpoints execute.
        out.write(' ');
        i++;
      } else if (c == '%') {
        if (i + 2 >= len) {
          throw new IllegalArgumentException("Incomplete percent-encoding in query parameter");
        }
        int hi = hexDigit(raw.charAt(i + 1));
        int lo = hexDigit(raw.charAt(i + 2));
        if (hi < 0 || lo < 0) {
          throw new IllegalArgumentException("Invalid percent-encoding in query parameter");
        }
        out.write((hi << 4) | lo);
        i += 3;
      } else if (c < 0x80) {
        out.write(c);
        i++;
      } else {
        int cp = raw.codePointAt(i);
        int count = Character.charCount(cp);
        byte[] bytes = raw.substring(i, i + count).getBytes(UTF_8);
        out.write(bytes, 0, bytes.length);
        i += count;
      }
    }
    return new String(out.toByteArray(), UTF_8);
  }

  public static String hash(String payload) throws NoSuchAlgorithmException {
    MessageDigest md = SHA256.get();
    md.reset();
    md.update(payload.getBytes(UTF_8));
    return Hex.encodeHexString(md.digest());
  }

  @VisibleForTesting
  public static String buildCanonicalRequest(
      String method,
      String uri,
      String signedHeaders,
      Map<String, String> headers,
      Map<String, String> queryParams,
      String payloadHash
  ) throws OS3Exception {
    return buildCanonicalRequestWithCanonicalUri(
        method,
        canonicalizeDecodedUri(uri),
        signedHeaders,
        headers,
        toEntryList(queryParams),
        payloadHash);
  }

  @VisibleForTesting
  static String buildCanonicalRequestForRawUri(
      String method,
      String rawUri,
      String signedHeaders,
      Map<String, String> headers,
      List<Map.Entry<String, String>> queryParams,
      String payloadHash
  ) throws OS3Exception {
    return buildCanonicalRequestWithCanonicalUri(
        method,
        canonicalizeRawUri(rawUri),
        signedHeaders,
        headers,
        queryParams,
        payloadHash);
  }

  private static String buildCanonicalRequestWithCanonicalUri(
      String method,
      String canonicalUri,
      String signedHeaders,
      Map<String, String> headers,
      List<Map.Entry<String, String>> queryParams,
      String payloadHash
  ) throws OS3Exception {
    if (StringUtils.isEmpty(signedHeaders)) {
      throw newError(S3_AUTHINFO_CREATION_ERROR);
    }

    String canonicalQueryStr = getQueryParamString(queryParams);
    StringBuilder canonicalHeaders = new StringBuilder();
    StringBuilder normalizedSignedHeaders = new StringBuilder();
    Set<String> signedHeaderSet = new HashSet<>();

    for (String rawHeader : StringUtils.splitPreserveAllTokens(signedHeaders, ';')) {
      if (rawHeader.isEmpty()) {
        throw newError(S3_AUTHINFO_CREATION_ERROR);
      }
      String header = rawHeader.toLowerCase(Locale.ROOT);
      if (!signedHeaderSet.add(header)) {
        throw newError(S3_AUTHINFO_CREATION_ERROR);
      }
      if (normalizedSignedHeaders.length() > 0) {
        normalizedSignedHeaders.append(';');
      }
      normalizedSignedHeaders.append(header);

      String headerValue = lookupHeader(headers, header);
      if (headerValue == null) {
        LOG.debug("Header {} not present in request but requested to be signed.", header);
        throw newError(S3_AUTHINFO_CREATION_ERROR);
      }
      canonicalHeaders.append(header)
          .append(':')
          .append(canonicalizeHeaderValue(headerValue))
          .append(NEWLINE);
    }

    validateCanonicalHeaders(signedHeaderSet, headers);

    return method + NEWLINE
        + canonicalUri + NEWLINE
        + canonicalQueryStr + NEWLINE
        + canonicalHeaders + NEWLINE
        + normalizedSignedHeaders + NEWLINE
        + payloadHash;
  }

  private static String lookupHeader(Map<String, String> headers, String lowerCaseHeader) {
    if (headers instanceof LowerCaseKeyStringMap) {
      return headers.get(lowerCaseHeader);
    }
    String direct = headers.get(lowerCaseHeader);
    if (direct != null || headers.containsKey(lowerCaseHeader)) {
      return direct;
    }
    for (Map.Entry<String, String> entry : headers.entrySet()) {
      if (entry.getKey() != null && entry.getKey().toLowerCase(Locale.ROOT).equals(lowerCaseHeader)) {
        return entry.getValue();
      }
    }
    return null;
  }

  /**
   * Trims leading/trailing spaces and tabs and collapses internal runs of spaces/tabs
   * into a single space, matching AWS SigV4 header value canonicalization.
   */
  static String canonicalizeHeaderValue(String value) {
    if (value == null || value.isEmpty()) {
      return value;
    }
    int len = value.length();
    int start = 0;
    while (start < len && isOws(value.charAt(start))) {
      start++;
    }
    int end = len;
    while (end > start && isOws(value.charAt(end - 1))) {
      end--;
    }
    if (start == end) {
      return "";
    }
    StringBuilder sb = new StringBuilder(end - start);
    boolean inSpace = false;
    for (int i = start; i < end; i++) {
      char c = value.charAt(i);
      if (isOws(c)) {
        if (!inSpace) {
          sb.append(' ');
          inSpace = true;
        }
      } else {
        sb.append(c);
        inSpace = false;
      }
    }
    return sb.toString();
  }

  private static boolean isOws(char c) {
    return c == ' ' || c == '\t';
  }

  static String canonicalizeDecodedUri(String uri) {
    List<String> encParts = new ArrayList<>();
    for (String p : StringUtils.splitPreserveAllTokens(uri, '/')) {
      encParts.add(urlEncode(p));
    }
    return join("/", encParts);
  }

  /**
   * Canonicalizes an already wire-encoded URI path for S3 SigV4 without double-encoding
   * existing percent-escapes or losing {@code %2F} vs {@code /} boundaries.
   */
  static String canonicalizeRawUri(String rawUri) {
    if (StringUtils.isEmpty(rawUri)) {
      return "/";
    }
    List<String> encParts = new ArrayList<>();
    for (String part : StringUtils.splitPreserveAllTokens(rawUri, '/')) {
      encParts.add(canonicalizeRawUriSegment(part));
    }
    return join("/", encParts);
  }

  private static String canonicalizeRawUriSegment(String segment) {
    if (segment.isEmpty()) {
      return "";
    }
    StringBuilder out = new StringBuilder(segment.length());
    int len = segment.length();
    int i = 0;
    while (i < len) {
      char c = segment.charAt(i);
      if (c == '%' && i + 2 < len) {
        int hi = hexDigit(segment.charAt(i + 1));
        int lo = hexDigit(segment.charAt(i + 2));
        if (hi >= 0 && lo >= 0) {
          // Preserve valid wire percent-escapes verbatim (e.g. %2e, %2f, %2F),
          // matching AWS SDK v2 and botocore S3 SigV4 signers.
          out.append(segment, i, i + 3);
          i += 3;
          continue;
        }
      }
      int cp = segment.codePointAt(i);
      int count = Character.charCount(cp);
      if (cp < 0x80) {
        if (isUnreservedAscii(cp)) {
          out.append((char) cp);
        } else {
          appendPercentHex(out, cp);
        }
      } else {
        byte[] bytes = segment.substring(i, i + count).getBytes(UTF_8);
        for (byte b : bytes) {
          appendPercentHex(out, b & 0xFF);
        }
      }
      i += count;
    }
    return out.toString();
  }

  private static boolean isUnreservedAscii(int b) {
    return (b >= 'A' && b <= 'Z')
        || (b >= 'a' && b <= 'z')
        || (b >= '0' && b <= '9')
        || b == '-' || b == '_' || b == '.' || b == '~';
  }

  private static void appendPercentHex(StringBuilder out, int b) {
    out.append('%')
        .append(UPPER_HEX[(b >>> 4) & 0x0F])
        .append(UPPER_HEX[b & 0x0F]);
  }

  private static int hexDigit(char c) {
    if (c >= '0' && c <= '9') {
      return c - '0';
    }
    if (c >= 'a' && c <= 'f') {
      return c - 'a' + 10;
    }
    if (c >= 'A' && c <= 'F') {
      return c - 'A' + 10;
    }
    return -1;
  }

  private static List<Map.Entry<String, String>> toEntryList(Map<String, String> queryMap) {
    if (queryMap == null || queryMap.isEmpty()) {
      return Collections.emptyList();
    }
    List<Map.Entry<String, String>> entries = new ArrayList<>(queryMap.size());
    for (Map.Entry<String, String> entry : queryMap.entrySet()) {
      entries.add(new SimpleImmutableEntry<>(
          entry.getKey(), entry.getValue() == null ? "" : entry.getValue()));
    }
    return entries;
  }

  /**
   * String join that also works with empty strings.
   *
   * @return joined string
   */
  private static String join(String glue, List<String> parts) {
    StringBuilder result = new StringBuilder();
    boolean addSeparator = false;
    for (String p : parts) {
      if (addSeparator) {
        result.append(glue);
      }
      result.append(p);
      addSeparator = true;
    }
    return result.toString();
  }

  private static String urlEncode(String str) {
    try {
      return StringUtils.replaceEach(S3Utils.urlEncode(str), URL_ENCODE_SEARCH_CHARS, URL_ENCODE_REPLACE_CHARS);
    } catch (UnsupportedEncodingException e) {
      throw new RuntimeException(e);
    }
  }

  private static String getQueryParamString(List<Map.Entry<String, String>> queryParams) {
    if (queryParams == null || queryParams.isEmpty()) {
      return "";
    }
    List<Map.Entry<String, String>> encoded = new ArrayList<>(queryParams.size());
    for (Map.Entry<String, String> entry : queryParams) {
      String key = entry.getKey();
      if ("X-Amz-Signature".equals(key)) {
        continue;
      }
      String value = entry.getValue() == null ? "" : entry.getValue();
      encoded.add(new SimpleImmutableEntry<>(urlEncode(key), urlEncode(value)));
    }
    encoded.sort(QUERY_ENTRY_COMPARATOR);

    StringBuilder result = new StringBuilder();
    for (Map.Entry<String, String> pair : encoded) {
      if (result.length() > 0) {
        result.append('&');
      }
      result.append(pair.getKey())
          .append('=')
          .append(pair.getValue());
    }
    return result.toString();
  }

  /**
   * According to AWS Sig V4 documentation:
   * https://docs.aws.amazon.com/IAM/latest/UserGuide/create-signed-request.html
   * The CanonicalHeaders list must include the following:
   * HTTP host header.
   * Any x-amz-* headers that you plan to include in your request must also be added.
   */
  private static void validateCanonicalHeaders(
      Set<String> signedHeaderSet,
      Map<String, String> headers)
      throws OS3Exception {
    if (!signedHeaderSet.contains(HOST)) {
      LOG.debug("The SignedHeaders list must include HTTP Host header");
      throw newError(S3_AUTHINFO_CREATION_ERROR);
    }
    for (String rawHeader : headers.keySet()) {
      if (rawHeader == null) {
        continue;
      }
      String header = rawHeader.toLowerCase(Locale.ROOT);
      if (!header.startsWith("x-amz-")) {
        continue;
      }
      if (!signedHeaderSet.contains(header)) {
        // According to AWS Signature V4 documentation using Authorization Header
        // https://docs.aws.amazon.com/AmazonS3/latest/API/sig-v4-header-based-auth.html
        // The x-amz-content-sha256 header is not required for CanonicalHeaders
        if (X_AMZ_CONTENT_SHA256.equals(header)) {
          continue;
        }
        LOG.debug("The SignedHeaders list must include all x-amz-* headers in the request");
        throw newError(S3_AUTHINFO_CREATION_ERROR);
      }
    }
  }
}
