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

import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.ACCESS_DENIED;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INTERNAL_ERROR;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INVALID_ARGUMENT;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.PAYLOAD_TOO_LARGE;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.S3_AUTHINFO_CREATION_ERROR;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.X_AMZ_CONTENT_SHA256_MISMATCH;
import static org.apache.hadoop.ozone.s3.util.S3Consts.X_AMZ_CONTENT_SHA256;
import static org.apache.hadoop.ozone.s3.util.S3Utils.wrapOS3Exception;

import com.google.common.annotations.VisibleForTesting;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.SequenceInputStream;
import java.net.URI;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import javax.annotation.Priority;
import javax.inject.Inject;
import javax.servlet.ServletContext;
import javax.ws.rs.container.ContainerRequestContext;
import javax.ws.rs.container.ContainerRequestFilter;
import javax.ws.rs.container.PreMatching;
import javax.ws.rs.core.Context;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.UriInfo;
import javax.ws.rs.ext.Provider;
import org.apache.commons.codec.binary.Hex;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.ozone.OzoneSecurityUtil;
import org.apache.hadoop.ozone.s3.exception.OS3Exception;
import org.apache.hadoop.ozone.s3.exception.S3ErrorTable;
import org.apache.hadoop.ozone.s3.signature.LocalS3AuthVerifier;
import org.apache.hadoop.ozone.s3.signature.SignatureInfo;
import org.apache.hadoop.ozone.s3.signature.SignatureInfo.Version;
import org.apache.hadoop.ozone.s3.signature.SignatureProcessor;
import org.apache.hadoop.ozone.s3.signature.StringToSignProducer;
import org.apache.hadoop.ozone.s3.signature.VerifiedLocalS3Request;
import org.apache.hadoop.ozone.s3.util.S3ContentSha256Type;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Filter used to construct string to sign from unfiltered request.
 * It should be executed before all other filters as the original
 * could be enriched later.
 */

@Provider
@PreMatching
@Priority(AuthorizationFilter.PRIORITY)
public class AuthorizationFilter implements ContainerRequestFilter {
  public static final int PRIORITY = 50;

  private static final int MAX_BUFFERED_PUT_HASH_BYTES = 256 * 1024;
  private static final int MAX_BUFFERED_POST_HASH_BYTES = 2 * 1024 * 1024;
  private static final Pattern SHA256_HEX_PATTERN = Pattern.compile("[0-9a-fA-F]{64}");

  private static final Logger LOG = LoggerFactory.getLogger(
      AuthorizationFilter.class);

  @Inject
  private SignatureProcessor signatureProcessor;

  @Inject
  private SignatureInfo signatureInfo;

  @Context
  private ServletContext servletContext;

  private LocalS3AuthVerifier localAuthVerifierOverride;

  @Override
  public void filter(ContainerRequestContext context) throws
      IOException {
    try {
      LocalS3AuthVerifier localVerifier = resolveLocalAuthVerifier();
      if (localVerifier != null) {
        OzoneConfiguration conf = OzoneConfigurationHolder.configuration();
        if (conf != null && OzoneSecurityUtil.isSecurityEnabled(conf)) {
          throw S3ErrorTable.newError(INTERNAL_ERROR)
              .withMessage("Local S3 verifier must not be active when Ozone security is enabled.");
        }
      }

      signatureInfo.initialize(signatureProcessor.parseSignature());
      String resource = extractResourcePath(context);
      if (localVerifier != null) {
        localVerifier.verifyPreCanonicalization(
            signatureInfo, context.getHeaderString(X_AMZ_CONTENT_SHA256), resource);
        signatureInfo.setStrToSign(
            StringToSignProducer.createSignatureBase(signatureInfo, context));
        VerifiedLocalS3Request verified = localVerifier.verifySignature(signatureInfo, resource);
        verifyBoundedPayloadHashIfRequired(context, signatureInfo, resource);
        context.setProperty(VerifiedLocalS3Request.REQUEST_PROPERTY, verified);
        return;
      }

      if (signatureInfo.getVersion() == Version.V4) {
        signatureInfo.setStrToSign(
            StringToSignProducer.createSignatureBase(signatureInfo, context));
      } else {
        LOG.debug("Unsupported AWS signature version: {}",
            signatureInfo.getVersion());
        throw S3ErrorTable.newError(S3_AUTHINFO_CREATION_ERROR, String.valueOf(signatureInfo.getVersion()));
      }

      String awsAccessId = signatureInfo.getAwsAccessId();
      // ONLY validate aws access id when needed.
      if (awsAccessId == null || awsAccessId.equals("")) {
        LOG.debug("Malformed s3 header. awsAccessID: {}", awsAccessId);
        throw S3ErrorTable.newError(ACCESS_DENIED);
      }
    } catch (OS3Exception ex) {
      LOG.debug("Error during Client Creation: ", ex);
      throw wrapOS3Exception(ex);
    } catch (Exception e) {
      // For any other critical errors during object creation throw Internal
      // error.
      LOG.debug("Error during Client Creation: ", e);
      throw wrapOS3Exception(S3ErrorTable.newError(INTERNAL_ERROR, e));
    }
  }

  /**
   * Verifies single-chunk hex {@code x-amz-content-sha256} on bounded control/XML and small
   * request bodies before endpoint dispatch; large streaming uploads continue to be verified
   * by {@code S3ObjectWriteGuard}.
   */
  private static void verifyBoundedPayloadHashIfRequired(ContainerRequestContext context,
      SignatureInfo info, String resource) throws IOException, NoSuchAlgorithmException, OS3Exception {
    if (!info.isSignPayload()) {
      return;
    }
    String payloadHash = info.getPayloadHash();
    S3ContentSha256Type payloadType = S3ContentSha256Type.fromHeaderValue(payloadHash);
    if (payloadType != S3ContentSha256Type.OTHER) {
      return;
    }
    if (payloadHash == null || !SHA256_HEX_PATTERN.matcher(payloadHash).matches()) {
      throw S3ErrorTable.newError(INVALID_ARGUMENT, resource)
          .withMessage("The " + X_AMZ_CONTENT_SHA256 + " header must contain 64 hexadecimal characters");
    }

    String method = context.getMethod();
    boolean isPost = "POST".equalsIgnoreCase(method);
    boolean isObjectOrPartPut = isObjectOrMultipartPartPut(context, method, resource);
    int maxBufferBytes = isPost ? MAX_BUFFERED_POST_HASH_BYTES : MAX_BUFFERED_PUT_HASH_BYTES;

    Long declaredContentLength = parseNonNegativeContentLength(context.getHeaderString(HttpHeaders.CONTENT_LENGTH));
    if (declaredContentLength != null && declaredContentLength > maxBufferBytes) {
      if (isObjectOrPartPut) {
        return;
      }
      throw S3ErrorTable.newError(PAYLOAD_TOO_LARGE, resource)
          .withMessage("Control request body exceeds maximum verifiable size of " + maxBufferBytes + " bytes.");
    }

    InputStream entityStream = context.getEntityStream();
    if (entityStream == null) {
      verifyDigestMatch(new byte[0], payloadHash, resource);
      return;
    }

    ByteArrayOutputStream buffer = new ByteArrayOutputStream();
    byte[] chunk = new byte[8192];
    int totalRead = 0;
    boolean exceededBuffer = false;
    while (true) {
      int limit = Math.min(chunk.length, (maxBufferBytes + 1) - totalRead);
      int n = entityStream.read(chunk, 0, limit);
      if (n == -1) {
        break;
      }
      buffer.write(chunk, 0, n);
      totalRead += n;
      if (totalRead > maxBufferBytes) {
        exceededBuffer = true;
        break;
      }
    }

    byte[] bufferedBytes = buffer.toByteArray();
    if (exceededBuffer) {
      if (isObjectOrPartPut) {
        context.setEntityStream(new SequenceInputStream(new ByteArrayInputStream(bufferedBytes), entityStream));
        return;
      }
      throw S3ErrorTable.newError(PAYLOAD_TOO_LARGE, resource)
          .withMessage("Control request body exceeds maximum verifiable size of " + maxBufferBytes + " bytes.");
    }

    context.setEntityStream(new ByteArrayInputStream(bufferedBytes));
    // Preserve endpoint Content-Length validation when an object/part PUT body was truncated.
    if (isObjectOrPartPut && declaredContentLength != null && bufferedBytes.length != declaredContentLength) {
      return;
    }
    verifyDigestMatch(bufferedBytes, payloadHash, resource);
  }

  /**
   * Returns {@code true} only for PUT requests routed to {@code ObjectEndpoint} object/part
   * writes whose single-chunk SHA-256 is verified by {@code S3ObjectWriteGuard}. All other
   * requests (POST control XML, bucket creation, bucket/object subresource PUTs) are bounded
   * and verified inside this filter.
   */
  private static boolean isObjectOrMultipartPartPut(
      ContainerRequestContext context, String method, String rawPath) {
    if (!"PUT".equalsIgnoreCase(method)) {
      return false;
    }
    UriInfo uriInfo = context.getUriInfo();
    URI requestUri = uriInfo != null ? uriInfo.getRequestUri() : null;
    String rawQuery = requestUri != null ? requestUri.getRawQuery() : null;
    if (rawQuery != null && !rawQuery.isEmpty()) {
      List<Map.Entry<String, String>> params;
      try {
        params = StringToSignProducer.parseRawQueryParameters(rawQuery);
      } catch (IllegalArgumentException ignored) {
        return false;
      }
      boolean hasPartNumber = false;
      boolean hasUploadId = false;
      for (Map.Entry<String, String> entry : params) {
        String key = entry.getKey();
        if ("partNumber".equals(key)) {
          hasPartNumber = true;
        } else if ("uploadId".equals(key)) {
          hasUploadId = true;
        } else if (!key.startsWith("X-Amz-")) {
          return false;
        }
      }
      if (!hasPartNumber || !hasUploadId) {
        return false;
      }
    }
    if (rawPath == null || rawPath.isEmpty() || "/".equals(rawPath)) {
      return false;
    }
    String trimmed = rawPath.startsWith("/") ? rawPath.substring(1) : rawPath;
    int slash = trimmed.indexOf('/');
    if (slash > 0 && slash < trimmed.length() - 1) {
      return true;
    }
    OzoneConfiguration conf = OzoneConfigurationHolder.configuration();
    return conf != null && conf.getTrimmedStrings(S3GatewayConfigKeys.OZONE_S3G_DOMAIN_NAME).length > 0;
  }

  private static void verifyDigestMatch(byte[] body, String expectedHex, String resource)
      throws NoSuchAlgorithmException, OS3Exception {
    MessageDigest md = MessageDigest.getInstance("SHA-256");
    String actualHex = Hex.encodeHexString(md.digest(body));
    if (!expectedHex.equalsIgnoreCase(actualHex)) {
      throw S3ErrorTable.newError(X_AMZ_CONTENT_SHA256_MISMATCH, resource);
    }
  }

  private static Long parseNonNegativeContentLength(String header) {
    if (header == null || header.isEmpty()) {
      return null;
    }
    try {
      long value = Long.parseLong(header.trim());
      return value >= 0 ? value : null;
    } catch (NumberFormatException ignored) {
      return null;
    }
  }

  private static String extractResourcePath(ContainerRequestContext context) {
    UriInfo uriInfo = context.getUriInfo();
    if (uriInfo == null) {
      return null;
    }
    URI requestUri = uriInfo.getRequestUri();
    return requestUri != null ? requestUri.getRawPath() : null;
  }

  private LocalS3AuthVerifier resolveLocalAuthVerifier() throws OS3Exception {
    if (localAuthVerifierOverride != null) {
      return localAuthVerifierOverride;
    }
    if (servletContext == null) {
      return null;
    }
    boolean authRequired = Boolean.TRUE.equals(
        servletContext.getAttribute(S3GatewayHttpServer.LOCAL_S3_AUTH_REQUIRED_ATTRIBUTE));
    Object attr = servletContext.getAttribute(S3GatewayHttpServer.LOCAL_S3_AUTH_VERIFIER_ATTRIBUTE);
    if (attr instanceof LocalS3AuthVerifier) {
      return (LocalS3AuthVerifier) attr;
    }
    if (authRequired || attr != null) {
      throw S3ErrorTable.newError(INTERNAL_ERROR)
          .withMessage("Local S3 authentication is enabled but its verifier is missing or invalid.");
    }
    return null;
  }

  @VisibleForTesting
  public void setSignatureParser(SignatureProcessor awsSignatureProcessor) {
    this.signatureProcessor = awsSignatureProcessor;
  }

  @VisibleForTesting
  public void setSignatureInfo(SignatureInfo signatureInfo) {
    this.signatureInfo = signatureInfo;
  }

  @VisibleForTesting
  public void setLocalAuthVerifier(LocalS3AuthVerifier localAuthVerifier) {
    this.localAuthVerifierOverride = localAuthVerifier;
  }

  @VisibleForTesting
  void setServletContext(ServletContext servletContext) {
    this.servletContext = servletContext;
  }

  @VisibleForTesting
  public SignatureInfo getSignatureInfo() {
    return signatureInfo;
  }
}
