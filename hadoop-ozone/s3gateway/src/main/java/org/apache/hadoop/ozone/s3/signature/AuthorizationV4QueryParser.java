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

import static org.apache.commons.lang3.StringUtils.isEmpty;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.AUTHORIZATION_QUERY_PARAMETERS_ERROR;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.REQUEST_TIME_TOO_SKEWED;
import static org.apache.hadoop.ozone.s3.signature.AuthorizationV4HeaderParser.SIGV4_MAX_REQUEST_SKEW_SECONDS;
import static org.apache.hadoop.ozone.s3.signature.SignatureProcessor.AWS4_SIGNING_ALGORITHM;
import static org.apache.hadoop.ozone.s3.signature.SignatureProcessor.DATE_FORMATTER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.UNSIGNED_PAYLOAD;
import static org.apache.hadoop.ozone.s3.util.S3Utils.urlDecode;

import com.google.common.annotations.VisibleForTesting;
import java.io.UnsupportedEncodingException;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZonedDateTime;
import java.time.format.DateTimeParseException;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.apache.commons.codec.DecoderException;
import org.apache.commons.codec.binary.Hex;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.ozone.s3.signature.SignatureInfo.Version;

/**
 * Parser for getting auth info from query parameters.
 * <p>
 * See: https://docs.aws.amazon
 * .com/AmazonS3/latest/API/sigv4-query-string-auth.html
 */
public class AuthorizationV4QueryParser implements SignatureParser {

  private static final long X_AMZ_EXPIRES_MIN = 1L;
  private static final long X_AMZ_EXPIRES_MAX = 604800L;
  private static final String AWS_REQUEST = "aws4_request";
  private static final Set<String> SIGNING_QUERY_PARAMS = Collections.unmodifiableSet(new HashSet<>(Arrays.asList(
      "X-Amz-Algorithm",
      "X-Amz-Credential",
      "X-Amz-Date",
      "X-Amz-Expires",
      "X-Amz-SignedHeaders",
      "X-Amz-Signature",
      "X-Amz-Security-Token")));

  private final Map<String, String> queryParameters;
  private final Clock clock;
  private final boolean credentialAlreadyDecoded;
  private final boolean hasDuplicateSigningParam;

  public AuthorizationV4QueryParser(Map<String, String> queryParameters) {
    this(queryParameters, Clock.systemUTC(), false);
  }

  @VisibleForTesting
  public AuthorizationV4QueryParser(Map<String, String> queryParameters, Clock clock) {
    this(queryParameters, clock, false);
  }

  public AuthorizationV4QueryParser(List<Map.Entry<String, String>> queryParameters, Clock clock,
      boolean credentialAlreadyDecoded) {
    this.clock = Objects.requireNonNull(clock, "clock");
    this.credentialAlreadyDecoded = credentialAlreadyDecoded;
    Map<String, String> extracted = new HashMap<>();
    boolean duplicate = false;
    if (queryParameters != null) {
      for (Map.Entry<String, String> entry : queryParameters) {
        String key = entry.getKey();
        if (key == null) {
          continue;
        }
        if (SIGNING_QUERY_PARAMS.contains(key)) {
          if (extracted.containsKey(key)) {
            duplicate = true;
          } else {
            extracted.put(key, entry.getValue());
          }
        } else {
          extracted.putIfAbsent(key, entry.getValue());
        }
      }
    }
    this.queryParameters = extracted;
    this.hasDuplicateSigningParam = duplicate;
  }

  private AuthorizationV4QueryParser(Map<String, String> queryParameters, Clock clock,
      boolean credentialAlreadyDecoded) {
    this.queryParameters = queryParameters;
    this.clock = Objects.requireNonNull(clock, "clock");
    this.credentialAlreadyDecoded = credentialAlreadyDecoded;
    this.hasDuplicateSigningParam = false;
  }

  @Override
  public SignatureInfo parseSignature() throws MalformedResourceException {
    boolean hasQueryAuthParam = queryParameters.containsKey("X-Amz-Signature")
        || queryParameters.containsKey("X-Amz-Algorithm")
        || queryParameters.containsKey("X-Amz-Credential");
    if (!hasQueryAuthParam) {
      return null;
    }
    if (hasDuplicateSigningParam) {
      throw new MalformedResourceException(AUTHORIZATION_QUERY_PARAMETERS_ERROR,
          "Duplicate authorization query parameters.");
    }

    validateAlgorithm();
    try {
      validateDateAndExpires();
    } catch (DateTimeParseException ex) {
      throw new MalformedResourceException(AUTHORIZATION_QUERY_PARAMETERS_ERROR,
          "Invalid X-Amz-Date format: " + queryParameters.get("X-Amz-Date"));
    }

    final String rawCredential = queryParameters.get("X-Amz-Credential");
    if (rawCredential == null) {
      throw new MalformedResourceException(AUTHORIZATION_QUERY_PARAMETERS_ERROR,
          "Missing X-Amz-Credential query parameter.");
    }

    Credential credential;
    try {
      String decodedCredential = credentialAlreadyDecoded ? rawCredential : urlDecode(rawCredential);
      credential = new Credential(decodedCredential);
    } catch (UnsupportedEncodingException | IllegalArgumentException e) {
      throw new MalformedResourceException(AUTHORIZATION_QUERY_PARAMETERS_ERROR,
          "X-Amz-Credential is not proper URL encoded rawCredential:" + rawCredential);
    } catch (MalformedResourceException e) {
      if (e.getErrorCode() != null) {
        throw e;
      }
      throw new MalformedResourceException(AUTHORIZATION_QUERY_PARAMETERS_ERROR, e.getResource());
    }
    validateCredential(credential);
    validateSignedHeaders();
    validateSignature();

    return new SignatureInfo.Builder(Version.V4)
        .setDate(credential.getDate())
        .setDateTime(queryParameters.get("X-Amz-Date"))
        .setAwsAccessId(credential.getAccessKeyID())
        .setSignature(queryParameters.get("X-Amz-Signature"))
        .setSignedHeaders(queryParameters.get("X-Amz-SignedHeaders"))
        .setCredentialScope(credential.createScope())
        .setAlgorithm(queryParameters.get("X-Amz-Algorithm"))
        .setService(credential.getAwsService())
        .setSignPayload(false)
        .setPayloadHash(UNSIGNED_PAYLOAD)
        .build();
  }

  /**
   * Validate if algorithm is in expected format.
   */
  private void validateAlgorithm() throws MalformedResourceException {
    String algorithm = queryParameters.get("X-Amz-Algorithm");
    if (algorithm == null) {
      throw new MalformedResourceException(AUTHORIZATION_QUERY_PARAMETERS_ERROR,
          "Unspecified signature algorithm.");
    }
    if (isEmpty(algorithm) || !algorithm.equals(AWS4_SIGNING_ALGORITHM)) {
      throw new MalformedResourceException(AUTHORIZATION_QUERY_PARAMETERS_ERROR,
          "Unsupported signature algorithm: " + algorithm);
    }
  }

  /**
   * Validates Date and Expires Query parameters.
   * According to AWS documentation:
   * https://docs.aws.amazon.com/AmazonS3/latest/
   * API/sigv4-query-string-auth.html
   * X-Amz-Date: The date and time format must follow the
   * ISO 8601 standard, and must be formatted with the
   * "yyyyMMddTHHmmssZ" format
   * X-Amz-Expires: The minimum value you can set is 1,
   * and the maximum is 604800
   */
  @VisibleForTesting
  protected void validateDateAndExpires()
      throws MalformedResourceException, DateTimeParseException {
    final String dateString = queryParameters.get("X-Amz-Date");
    final String expiresString = queryParameters.get("X-Amz-Expires");
    if (dateString == null ||
        expiresString == null ||
        dateString.isEmpty() ||
        expiresString.isEmpty()) {
      throw new MalformedResourceException(AUTHORIZATION_QUERY_PARAMETERS_ERROR,
          "dateString or expiresString are missing or empty.");
    }
    if (expiresString.charAt(0) == '+') {
      throw new MalformedResourceException(AUTHORIZATION_QUERY_PARAMETERS_ERROR,
          "Invalid X-Amz-Expires format: " + expiresString);
    }
    final long expires;
    try {
      expires = Long.parseLong(expiresString);
    } catch (NumberFormatException ex) {
      throw new MalformedResourceException(AUTHORIZATION_QUERY_PARAMETERS_ERROR,
          "Invalid X-Amz-Expires value: " + expiresString);
    }
    if (expires >= X_AMZ_EXPIRES_MIN && expires <= X_AMZ_EXPIRES_MAX) {
      Instant signingTime = ZonedDateTime.parse(dateString, StringToSignProducer.TIME_FORMATTER).toInstant();
      Instant now = clock.instant();
      if (signingTime.isAfter(now.plusSeconds(SIGV4_MAX_REQUEST_SKEW_SECONDS))) {
        throw new MalformedResourceException(REQUEST_TIME_TOO_SKEWED, dateString);
      }
      if (!now.isBefore(signingTime.plusSeconds(expires))) {
        // An expired pre-signed URL is an authorization failure (403), not a
        // malformed query (400).
        throw new AccessDeniedResourceException("Pre-signed S3 url is expired. "
            + "dateString:" + dateString
            + " expiresString:" + expiresString);
      }
    } else {
      // An out-of-range X-Amz-Expires is rejected by AWS with 403, not 400.
      throw new AccessDeniedResourceException("Invalid expiry duration. "
          + "X-Amz-Expires should be between " + X_AMZ_EXPIRES_MIN
          + " and " + X_AMZ_EXPIRES_MAX + " expiresString:" + expiresString);
    }
  }

  private void validateCredential(Credential credential)
      throws MalformedResourceException {
    if (credential.getAccessKeyID().isEmpty()) {
      throw new MalformedResourceException(AUTHORIZATION_QUERY_PARAMETERS_ERROR,
          "AWS access id is empty. credential: " + credential);
    }
    if (credential.getAwsRegion().isEmpty()) {
      throw new MalformedResourceException(AUTHORIZATION_QUERY_PARAMETERS_ERROR,
          "AWS region is empty. credential: " + credential);
    }
    if (credential.getAwsRequest().isEmpty() ||
            !(credential.getAwsRequest().equals(AWS_REQUEST))) {
      throw new MalformedResourceException(AUTHORIZATION_QUERY_PARAMETERS_ERROR,
          "AWS request is empty or invalid. credential:" + credential);
    }
    if (credential.getAwsService().isEmpty()) {
      throw new MalformedResourceException(AUTHORIZATION_QUERY_PARAMETERS_ERROR,
          "AWS service is empty. credential:" + credential);
    }
    // Date should not be empty, properly formatted, and match X-Amz-Date.
    if (!credential.getDate().isEmpty()) {
      try {
        LocalDate.parse(credential.getDate(), DATE_FORMATTER);
        Credential.validateScopeDateMatchesAmzDate(credential.getDate(),
            queryParameters.get("X-Amz-Date"), credential.getCredential());
      } catch (DateTimeParseException ex) {
        throw new MalformedResourceException(AUTHORIZATION_QUERY_PARAMETERS_ERROR,
            "AWS date format is invalid. credential:" + credential);
      }
    } else {
      throw new MalformedResourceException(AUTHORIZATION_QUERY_PARAMETERS_ERROR,
          "AWS date is empty. credential:" + credential);
    }
  }

  /**
   * Validate Signed headers.
   */
  private void validateSignedHeaders() throws MalformedResourceException {
    String signedHeadersStr = queryParameters.get("X-Amz-SignedHeaders");
    if (signedHeadersStr == null || isEmpty(signedHeadersStr)) {
      throw new MalformedResourceException(AUTHORIZATION_QUERY_PARAMETERS_ERROR, "No signed headers found.");
    }
    for (String header : StringUtils.splitPreserveAllTokens(signedHeadersStr, ';')) {
      if (header.isEmpty()) {
        throw new MalformedResourceException(AUTHORIZATION_QUERY_PARAMETERS_ERROR,
            "Invalid X-Amz-SignedHeaders: " + signedHeadersStr);
      }
    }
  }

  /**
   * Validate signature.
   */
  private void validateSignature() throws MalformedResourceException {
    String signature = queryParameters.get("X-Amz-Signature");
    if (isEmpty(signature)) {
      throw new MalformedResourceException(AUTHORIZATION_QUERY_PARAMETERS_ERROR, "Signature is empty.");
    }
    try {
      Hex.decodeHex(signature);
    } catch (DecoderException e) {
      throw new MalformedResourceException(AUTHORIZATION_QUERY_PARAMETERS_ERROR,
          "Signature:" + signature + " should be in hexa-decimal encoding.");
    }
  }
}
