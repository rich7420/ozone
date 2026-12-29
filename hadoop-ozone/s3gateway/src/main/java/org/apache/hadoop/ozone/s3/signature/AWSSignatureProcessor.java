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

import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.ACCESS_DENIED;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.AUTHORIZATION_QUERY_PARAMETERS_ERROR;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.MALFORMED_HEADER;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.PAYLOAD_TOO_LARGE;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.S3_AUTHINFO_CREATION_ERROR;
import static org.apache.hadoop.ozone.s3.util.S3Consts.UNSIGNED_PAYLOAD;
import static org.apache.hadoop.ozone.s3.util.S3Consts.X_AMZ_CONTENT_SHA256;
import static org.apache.hadoop.ozone.s3sts.S3STSConfigKeys.OZONE_S3G_STS_PAYLOAD_HASH_MAX_VALUE;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Strings;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import javax.enterprise.context.RequestScoped;
import javax.ws.rs.container.ContainerRequestContext;
import javax.ws.rs.core.Context;
import javax.ws.rs.core.MultivaluedMap;
import javax.ws.rs.core.UriInfo;
import org.apache.commons.codec.binary.Hex;
import org.apache.hadoop.ozone.audit.AuditEventStatus;
import org.apache.hadoop.ozone.audit.AuditLogger;
import org.apache.hadoop.ozone.audit.AuditLoggerType;
import org.apache.hadoop.ozone.audit.AuditMessage;
import org.apache.hadoop.ozone.s3.HeaderPreprocessor;
import org.apache.hadoop.ozone.s3.exception.OS3Exception;
import org.apache.hadoop.ozone.s3.exception.OSTSException;
import org.apache.hadoop.ozone.s3.exception.S3ErrorTable;
import org.apache.hadoop.ozone.s3.signature.SignatureInfo.Version;
import org.apache.hadoop.ozone.s3.util.AuditUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Parser to process AWS V2 and V4 auth request. Creates string to sign and auth
 * header. For more details refer to AWS documentation https://docs.aws
 * .amazon.com/general/latest/gr/sigv4-create-canonical-request.html.
 **/
@RequestScoped
public class AWSSignatureProcessor implements SignatureProcessor {

  private static final Logger LOG =
      LoggerFactory.getLogger(AWSSignatureProcessor.class);

  private static final AuditLogger AUDIT =
      new AuditLogger(AuditLoggerType.S3GLOGGER);

  private static final String X_AMZ_SECURITY_TOKEN = "x-amz-security-token";

  private Clock clock = Clock.systemUTC();

  @Context
  private ContainerRequestContext context;

  @Override
  public SignatureInfo parseSignature() throws OS3Exception, IOException, NoSuchAlgorithmException {

    LowerCaseKeyStringMap headers =
        LowerCaseKeyStringMap.fromHeaderMap(context.getHeaders());

    String authHeader = headers.get("Authorization");

    UriInfo uriInfo = context.getUriInfo();
    URI requestUri = uriInfo != null ? uriInfo.getRequestUri() : null;
    String rawQuery = requestUri != null ? requestUri.getRawQuery() : null;
    List<Map.Entry<String, String>> queryParams;
    boolean queryParamsDecodedOnce;
    if (rawQuery != null) {
      try {
        queryParams = StringToSignProducer.parseRawQueryParameters(rawQuery);
      } catch (IllegalArgumentException e) {
        throw S3ErrorTable.newError(AUTHORIZATION_QUERY_PARAMETERS_ERROR,
            requestUri.getRawPath());
      }
      queryParamsDecodedOnce = true;
    } else if (uriInfo != null) {
      queryParams = StringToSignProducer.fromMultiValuedMap(uriInfo.getQueryParameters());
      queryParamsDecodedOnce = false;
    } else {
      queryParams = Collections.emptyList();
      queryParamsDecodedOnce = false;
    }

    List<SignatureParser> signatureParsers = new ArrayList<>();
    signatureParsers.add(new AuthorizationV4HeaderParser(authHeader,
        headers.get(StringToSignProducer.X_AMAZ_DATE), clock));
    signatureParsers.add(new AuthorizationV4QueryParser(
        queryParams, clock, queryParamsDecodedOnce));
    signatureParsers.add(new AuthorizationV2HeaderParser(authHeader));

    SignatureInfo signatureInfo = null;
    for (SignatureParser parser : signatureParsers) {
      try {
        signatureInfo = parser.parseSignature();
      } catch (AccessDeniedResourceException e) {
        AUDIT.logAuthFailure(buildAuthFailureMessage(e));
        throw S3ErrorTable.newError(ACCESS_DENIED, e.getResource());
      } catch (MalformedResourceException e) {
        AUDIT.logAuthFailure(buildAuthFailureMessage(e));
        S3ErrorTable error = e.getErrorCode() != null ? e.getErrorCode() : MALFORMED_HEADER;
        throw S3ErrorTable.newError(error, e.getResource());
      }
      if (signatureInfo != null) {
        break;
      }
    }
    if (signatureInfo == null) {
      signatureInfo = new SignatureInfo.Builder(Version.NONE).setService("s3").build();
    }

    // Capture STS session token if present (header-based or query-based).
    // - Header-based SigV4: x-amz-security-token
    // - Query-based (for presigned URLs): X-Amz-Security-Token
    final String sessionToken = extractSessionToken(headers, queryParams);
    if (sessionToken != null && !sessionToken.isEmpty()) {
      signatureInfo.setSessionToken(sessionToken);
    }

    String payloadHash = getPayloadHash(headers, signatureInfo);
    signatureInfo.setPayloadHash(payloadHash);
    if (requestUri != null) {
      signatureInfo.setRawUnfilteredURI(requestUri.getRawPath());
    }
    return signatureInfo;
  }

  private String extractSessionToken(LowerCaseKeyStringMap headers,
      List<Map.Entry<String, String>> queryParams) {
    // Header-based token
    final String headerToken = headers.get(X_AMZ_SECURITY_TOKEN);
    if (headerToken != null && !headerToken.isEmpty()) {
      return headerToken;
    }

    // Query-based token - this would be used for presigned URLs
    if (queryParams == null) {
      return null;
    }
    for (Map.Entry<String, String> entry : queryParams) {
      final String key = entry.getKey();
      if (Strings.isNullOrEmpty(key)) {
        continue;
      }
      if (key.compareToIgnoreCase(X_AMZ_SECURITY_TOKEN) == 0) {
        final String value = entry.getValue();
        if (value != null && !value.isEmpty()) {
          return value;
        }
      }
    }
    return null;
  }

  private String getPayloadHash(Map<String, String> headers, SignatureInfo signatureInfo)
      throws OS3Exception, NoSuchAlgorithmException, IOException {
    if (signatureInfo.getVersion() == Version.NONE) {
      return null;
    }
    if (signatureInfo.getVersion() == Version.V2) {
      throw S3ErrorTable.newError(S3_AUTHINFO_CREATION_ERROR);
    }
    if ("s3".equals(signatureInfo.getService())) {
      if (!signatureInfo.isSignPayload()) {
        // According to AWS Signature V4 documentation using Query Parameters
        // https://docs.aws.amazon.com/AmazonS3/latest/API/sigv4-query-string-auth.html
        return UNSIGNED_PAYLOAD;
      }
      String contentSignatureHeaderValue = headers.get(X_AMZ_CONTENT_SHA256);
      // According to AWS Signature V4 documentation using Authorization Header
      // https://docs.aws.amazon.com/AmazonS3/latest/API/sig-v4-header-based-auth.html
      // The x-amz-content-sha256 header is required
      // for all AWS Signature Version 4 requests using Authorization header.
      if (contentSignatureHeaderValue == null) {
        LOG.debug("The request must include {} header for signed payload", X_AMZ_CONTENT_SHA256);
        throw S3ErrorTable.newError(S3_AUTHINFO_CREATION_ERROR);
      }
      // Simply return the header value of x-amz-content-sha256 as the payload hash
      // These are the possible cases:
      // 1. Actual payload checksum for single chunk upload
      // 2. Unsigned payloads for multiple chunks upload
      //    - UNSIGNED-PAYLOAD
      //    - STREAMING-UNSIGNED-PAYLOAD-TRAILER
      // 3. Signed payloads for multiple chunks upload
      //    - STREAMING-AWS4-HMAC-SHA256-PAYLOAD
      //    - STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER
      //    - STREAMING-AWS4-ECDSA-P256-SHA256-PAYLOAD
      //    - STREAMING-AWS4-ECDSA-P256-SHA256-PAYLOAD-TRAILER
      return contentSignatureHeaderValue;
    }
    if ("sts".equals(signatureInfo.getService())) {
      // For STS payload hash is calculated over the body
      InputStream in = context.getEntityStream();
      byte[] body = readAllBytes(in);
      String payloadHash = Hex.encodeHexString(MessageDigest.getInstance("SHA-256").digest(body));
      context.setEntityStream(new ByteArrayInputStream(body));
      return payloadHash;
    }
    return signatureInfo.isSignPayload() ? headers.get(X_AMZ_CONTENT_SHA256) : UNSIGNED_PAYLOAD;
  }

  private AuditMessage buildAuthFailureMessage(MalformedResourceException e) {
    AuditMessage message = new AuditMessage.Builder()
        .forOperation(AuthOperation.fromContext(context))
        .withParams(AuditUtils.getAuditParameters(context))
        .atIp(AuditUtils.getClientIpAddress(context))
        .withResult(AuditEventStatus.FAILURE)
        .withException(e)
        .build();
    return message;
  }

  private byte[] readAllBytes(InputStream in) throws OS3Exception, IOException {
    ByteArrayOutputStream buffer = new ByteArrayOutputStream();
    byte[] chunk = new byte[8192];
    int totalRead = 0;
    int n;
    while ((n = in.read(chunk)) != -1) {
      if (totalRead + n > OZONE_S3G_STS_PAYLOAD_HASH_MAX_VALUE) {
        throw new OSTSException(PAYLOAD_TOO_LARGE);
      }
      buffer.write(chunk, 0, n);
      totalRead += n;
    }
    return buffer.toByteArray();
  }

  @VisibleForTesting
  public void setContext(ContainerRequestContext context) {
    this.context = context;
  }

  @VisibleForTesting
  public void setClock(Clock clock) {
    this.clock = Objects.requireNonNull(clock, "clock");
  }

  /**
   * A simple map which forces lower case key usage.
   */
  public static class LowerCaseKeyStringMap implements Map<String, String> {

    private Map<String, String> delegate;

    public LowerCaseKeyStringMap() {
      this.delegate = new HashMap<>();
    }

    public static LowerCaseKeyStringMap fromHeaderMap(
        MultivaluedMap<String, String> rawHeaders
    ) {
      // Header map is mutable; snapshot with Locale.ROOT lower-case keys and
      // comma-combined canonicalized values preserving wire order.
      final LowerCaseKeyStringMap headers = new LowerCaseKeyStringMap();

      for (Entry<String, List<String>> headerEntry : rawHeaders.entrySet()) {
        List<String> values = headerEntry.getValue();
        if (values == null || values.isEmpty()) {
          continue;
        }
        String headerKey = headerEntry.getKey();
        if (headerKey == null) {
          continue;
        }
        for (String rawValue : values) {
          if (rawValue == null) {
            continue;
          }
          String canonicalValue = StringToSignProducer.canonicalizeHeaderValue(rawValue);
          if (headers.containsKey(headerKey)) {
            headers.put(headerKey, headers.get(headerKey) + "," + canonicalValue);
          } else {
            headers.put(headerKey, canonicalValue);
          }
        }
      }

      headers.fixContentType();
      return headers;
    }

    @VisibleForTesting
    protected void fixContentType() {
      // In case EmptyContentTypeFilter or HeaderPreprocessor executed before us,
      // restore the original content type.
      if (containsKey(HeaderPreprocessor.ORIGINAL_CONTENT_TYPE)) {
        put(HeaderPreprocessor.CONTENT_TYPE,
            get(HeaderPreprocessor.ORIGINAL_CONTENT_TYPE));
      }
    }

    @Override
    public int size() {
      return delegate.size();
    }

    @Override
    public boolean isEmpty() {
      return delegate.isEmpty();
    }

    @Override
    public boolean containsKey(Object key) {
      return delegate.containsKey(key.toString().toLowerCase(Locale.ROOT));
    }

    @Override
    public boolean containsValue(Object value) {
      return delegate.containsValue(value);
    }

    @Override
    public String get(Object key) {
      return delegate.get(key.toString().toLowerCase(Locale.ROOT));
    }

    @Override
    public String put(String key, String value) {
      return delegate.put(key.toLowerCase(Locale.ROOT), value);
    }

    @Override
    public String remove(Object key) {
      return delegate.remove(key.toString().toLowerCase(Locale.ROOT));
    }

    @Override
    public void putAll(Map<? extends String, ? extends String> m) {
      for (Entry<? extends String, ? extends String> entry : m.entrySet()) {
        put(entry.getKey().toLowerCase(Locale.ROOT), entry.getValue());
      }
    }

    @Override
    public void clear() {
      delegate.clear();
    }

    @Override
    public Set<String> keySet() {
      return delegate.keySet();
    }

    @Override
    public Collection<String> values() {
      return delegate.values();
    }

    @Override
    public Set<Entry<String, String>> entrySet() {
      return delegate.entrySet();
    }
  }
}
