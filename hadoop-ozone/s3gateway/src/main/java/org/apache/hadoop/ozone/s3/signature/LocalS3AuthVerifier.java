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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.ACCESS_DENIED;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.AUTHORIZATION_QUERY_PARAMETERS_ERROR;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INVALID_ACCESS_KEY_ID;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.MALFORMED_HEADER;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.SIGNATURE_DOES_NOT_MATCH;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.newError;

import jakarta.annotation.Nullable;
import java.security.InvalidKeyException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.Locale;
import java.util.Objects;
import javax.crypto.spec.SecretKeySpec;
import org.apache.commons.codec.DecoderException;
import org.apache.commons.codec.binary.Hex;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.ozone.om.AWSV4AuthValidator;
import org.apache.hadoop.ozone.s3.exception.OS3Exception;
import org.apache.hadoop.ozone.s3.exception.S3ErrorTable;
import org.apache.hadoop.ozone.s3.signature.SignatureInfo.Version;
import org.apache.hadoop.ozone.s3.util.S3ContentSha256Type;
import org.apache.hadoop.ozone.security.HmacSha256;

/**
 * In-memory AWS SigV4 credential verifier used exclusively by {@code ozone local} when
 * local S3 authentication is enabled.
 *
 * <p>Credentials are held only in JVM memory and are never placed into {@code OzoneConfiguration},
 * JMX, or {@link #toString()}.
 */
public final class LocalS3AuthVerifier {

  private static final int SIGV4_SIGNATURE_HEX_LENGTH = 64;
  private static final int SIGV4_SIGNATURE_BYTE_LENGTH = 32;
  private static final String EXPECTED_SERVICE = "s3";
  private static final String EXPECTED_TERMINATOR = "aws4_request";

  private final String accessKey;
  private final byte[] accessKeyBytes;
  private final String secretKey;
  private final String region;

  public LocalS3AuthVerifier(String accessKey, String secretKey, String region) {
    if (StringUtils.isEmpty(accessKey)) {
      throw new IllegalArgumentException("Local S3 access key must not be empty.");
    }
    if (StringUtils.isEmpty(secretKey)) {
      throw new IllegalArgumentException("Local S3 secret key must not be empty.");
    }
    if (StringUtils.isEmpty(region)) {
      throw new IllegalArgumentException("Local S3 region must not be empty.");
    }
    this.accessKey = accessKey;
    this.accessKeyBytes = accessKey.getBytes(UTF_8);
    this.secretKey = secretKey;
    this.region = region;
  }

  public String getAccessKey() {
    return accessKey;
  }

  public String getRegion() {
    return region;
  }

  /**
   * Validates authentication version, scope, access key, session token absence, and presigned
   * streaming rules before computing the canonical request.
   */
  public void verifyPreCanonicalization(SignatureInfo info, @Nullable String contentSha256Header,
      @Nullable String resource) throws OS3Exception {
    Objects.requireNonNull(info, "signatureInfo");
    if (info.getVersion() != Version.V4) {
      throw newError(ACCESS_DENIED, resource);
    }
    if (StringUtils.isNotEmpty(info.getSessionToken())) {
      throw newError(ACCESS_DENIED, resource)
          .withMessage("Temporary security tokens are not supported by local S3 authentication.");
    }
    S3ErrorTable malformedError = info.isSignPayload()
        ? MALFORMED_HEADER : AUTHORIZATION_QUERY_PARAMETERS_ERROR;
    validateCredentialScope(info.getCredentialScope(), malformedError, resource);

    String providedAccessKey = info.getAwsAccessId();
    if (providedAccessKey == null
        || !MessageDigest.isEqual(accessKeyBytes, providedAccessKey.getBytes(UTF_8))) {
      throw newError(INVALID_ACCESS_KEY_ID, resource);
    }
    if (!info.isSignPayload() && contentSha256Header != null
        && S3ContentSha256Type.fromHeaderValue(contentSha256Header).isHmacSignedStreaming()) {
      throw newError(AUTHORIZATION_QUERY_PARAMETERS_ERROR, resource)
          .withMessage("Presigned URLs cannot be combined with HMAC-signed streaming payloads.");
    }
  }

  /**
   * Verifies the SigV4 signature against the computed {@code stringToSign} using constant-time comparison.
   */
  public VerifiedLocalS3Request verifySignature(SignatureInfo info, @Nullable String resource)
      throws OS3Exception {
    Objects.requireNonNull(info, "signatureInfo");
    String providedSignature = info.getSignature();
    byte[] decodedSignature = decodeSignatureHex(providedSignature, resource);

    String stringToSign = info.getStringToSign();
    if (StringUtils.isEmpty(stringToSign)) {
      throw newError(SIGNATURE_DOES_NOT_MATCH, resource);
    }

    byte[] signingKey = AWSV4AuthValidator.getSigningKey(secretKey, stringToSign);
    try {
      byte[] expectedSignature = hmacSha256(signingKey, stringToSign);
      if (!MessageDigest.isEqual(expectedSignature, decodedSignature)) {
        throw newError(SIGNATURE_DOES_NOT_MATCH, resource);
      }

      boolean retainForStreaming = info.isSignPayload()
          && S3ContentSha256Type.fromHeaderValue(info.getPayloadHash()).isHmacSignedStreaming();
      return new VerifiedLocalS3Request(
          info.getDateTime(),
          info.getCredentialScope(),
          providedSignature.toLowerCase(Locale.ROOT),
          retainForStreaming ? signingKey : null);
    } finally {
      Arrays.fill(signingKey, (byte) 0);
    }
  }

  private void validateCredentialScope(@Nullable String credentialScope, S3ErrorTable malformedError,
      @Nullable String resource) throws OS3Exception {
    if (StringUtils.isEmpty(credentialScope)) {
      throw newError(malformedError, resource);
    }
    String[] parts = StringUtils.splitPreserveAllTokens(credentialScope, '/');
    if (parts.length != 4) {
      throw newError(malformedError, resource);
    }
    String scopeRegion = parts[1];
    String scopeService = parts[2];
    String scopeTerminator = parts[3];
    if (!EXPECTED_SERVICE.equals(scopeService)) {
      throw newError(malformedError, resource)
          .withMessage("The authorization credential service is invalid; expected '" + EXPECTED_SERVICE + "'.");
    }
    if (!region.equals(scopeRegion)) {
      throw newError(malformedError, resource)
          .withMessage("The authorization credential region '" + scopeRegion
              + "' is wrong; expecting '" + region + "'.");
    }
    if (!EXPECTED_TERMINATOR.equals(scopeTerminator)) {
      throw newError(malformedError, resource);
    }
  }

  private static byte[] decodeSignatureHex(@Nullable String signature, @Nullable String resource)
      throws OS3Exception {
    if (signature == null || signature.length() != SIGV4_SIGNATURE_HEX_LENGTH) {
      throw newError(SIGNATURE_DOES_NOT_MATCH, resource);
    }
    try {
      byte[] decoded = Hex.decodeHex(signature);
      if (decoded.length != SIGV4_SIGNATURE_BYTE_LENGTH) {
        throw newError(SIGNATURE_DOES_NOT_MATCH, resource);
      }
      return decoded;
    } catch (DecoderException ex) {
      throw newError(SIGNATURE_DOES_NOT_MATCH, resource);
    }
  }

  private static byte[] hmacSha256(byte[] key, String message) {
    try {
      return HmacSha256.sign(new SecretKeySpec(key, HmacSha256.ALGORITHM), message);
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(HmacSha256.ALGORITHM + " not available", e);
    } catch (InvalidKeyException e) {
      throw new IllegalStateException("Failed to compute " + HmacSha256.ALGORITHM, e);
    }
  }

  @Override
  public String toString() {
    return "LocalS3AuthVerifier{accessKey='" + accessKey + "', region='" + region + "'}";
  }
}
