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

import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.AUTHORIZATION_QUERY_PARAMETERS_ERROR;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.MALFORMED_CREDENTIAL_DATE;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.REQUEST_TIME_TOO_SKEWED;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.HashMap;
import java.util.Map;
import org.apache.commons.codec.binary.Hex;
import org.apache.hadoop.ozone.s3.signature.AWSSignatureProcessor.LowerCaseKeyStringMap;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link AuthorizationV4QueryParser}.
 */
public class TestAuthorizationV4QueryParser {

  private static final String DATETIME = ZonedDateTime.now().format(
      StringToSignProducer.TIME_FORMATTER);
  private static final String CREDENTIAL_DATE = DATETIME.substring(0, 8);

  @Test
  public void testInvalidAlgorithm() {

    // Missing algorithm
    Map<String, String> parameters = new HashMap<>();
    parameters.put("X-Amz-Credential",
        "AKIAIOSFODNN7EXAMPLE%2F" + CREDENTIAL_DATE
            + "%2Fus-east-1%2Fs3%2Faws4_request");
    parameters.put("X-Amz-Date", DATETIME);
    parameters.put("X-Amz-Expires", "10000");
    parameters.put("X-Amz-SignedHeaders", "host");
    parameters.put("X-Amz-Signature",
        "aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404");
    assertThrows(MalformedResourceException.class,
        () -> new AuthorizationV4QueryParser(parameters).parseSignature());

    // Empty algorithm
    parameters.put("X-Amz-Algorithm", "");
    assertThrows(MalformedResourceException.class,
        () -> new AuthorizationV4QueryParser(parameters).parseSignature());

    // Invalid Algorithm
    parameters.put("X-Amz-Algorithm", "AWS4-ZAVC-HJUA123");
    assertThrows(MalformedResourceException.class,
        () -> new AuthorizationV4QueryParser(parameters).parseSignature());
  }

  @Test
  public void testInvalidDateExpiredHeaders() throws Exception {

    // Missing date
    Map<String, String> parameters = new HashMap<>();
    parameters.put("X-Amz-Algorithm", "AWS4-HMAC-SHA256");
    parameters.put("X-Amz-Credential",
        "AKIAIOSFODNN7EXAMPLE%2F" + CREDENTIAL_DATE
            + "%2Fus-east-1%2Fs3%2Faws4_request");
    parameters.put("X-Amz-Expires", "10000");
    parameters.put("X-Amz-SignedHeaders", "host");
    parameters.put("X-Amz-Signature",
        "aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404");
    // A genuinely malformed request (missing date) stays a 400, not 403.
    MalformedResourceException missingDate = assertThrows(
        MalformedResourceException.class,
        () -> new AuthorizationV4QueryParser(parameters).parseSignature());
    assertFalse(missingDate instanceof AccessDeniedResourceException);

    // Empty date
    parameters.put("X-Amz-Date", "");
    assertThrows(MalformedResourceException.class,
        () -> new AuthorizationV4QueryParser(parameters).parseSignature());

    // Invalid date format
    parameters.put("X-Amz-Date", ZonedDateTime.now().toString());
    assertThrows(MalformedResourceException.class,
        () -> new AuthorizationV4QueryParser(parameters).parseSignature());

    // Valid date, Missing expires
    parameters.put("X-Amz-Date", DATETIME);
    parameters.remove("X-Amz-Expires");
    assertThrows(MalformedResourceException.class,
        () -> new AuthorizationV4QueryParser(parameters).parseSignature());

    // Empty expires
    parameters.put("X-Amz-Expires", "");
    assertThrows(MalformedResourceException.class,
        () -> new AuthorizationV4QueryParser(parameters).parseSignature());

    // Out-of-range expires -> 403 (AccessDenied), not 400.
    parameters.put("X-Amz-Expires", "0");
    assertThrows(AccessDeniedResourceException.class,
        () -> new AuthorizationV4QueryParser(parameters).parseSignature());
    parameters.put("X-Amz-Expires", "604801");
    assertThrows(AccessDeniedResourceException.class,
        () -> new AuthorizationV4QueryParser(parameters).parseSignature());

    // Expired request -> 403 (AccessDenied), not 400.
    parameters.put("X-Amz-Credential",
        "AKIAIOSFODNN7EXAMPLE%2F20160801%2Fus-east-1%2Fs3%2Faws4_request");
    parameters.put("X-Amz-Date", "20160801T083241Z");
    parameters.put("X-Amz-Expires", "10000");
    assertThrows(AccessDeniedResourceException.class,
        () -> new AuthorizationV4QueryParser(parameters).parseSignature());

  }

  @Test()
  public void testUnExpiredHeaders() throws Exception {

    //GIVEN
    Map<String, String> parameters = new HashMap<>();
    parameters.put("X-Amz-Algorithm", "AWS4-HMAC-SHA256");
    parameters.put("X-Amz-Credential",
        "AKIAIOSFODNN7EXAMPLE%2F" + CREDENTIAL_DATE
            + "%2Fus-east-1%2Fs3%2Faws4_request");
    parameters.put("X-Amz-Date", DATETIME);
    parameters.put("X-Amz-Expires", "10000");
    parameters.put("X-Amz-SignedHeaders", "host");
    parameters.put("X-Amz-Signature",
        "aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404");


    AuthorizationV4QueryParser parser =
        new AuthorizationV4QueryParser(parameters);

    //WHEN
    parser.parseSignature();

    //THEN
    //passed
  }

  @Test
  public void testInvalidCredential() throws Exception {

    // Empty AWS access id
    Map<String, String> parameters = new HashMap<>();
    parameters.put("X-Amz-Algorithm", "AWS4-ZAVC-HJUA123");
    parameters.put("X-Amz-Credential",
        "%2F" + CREDENTIAL_DATE + "%2Fus-east-1%2Fs3%2Faws4_request");
    parameters.put("X-Amz-Date", DATETIME);
    parameters.put("X-Amz-Expires", "10000");
    parameters.put("X-Amz-SignedHeaders", "host");
    parameters.put("X-Amz-Signature",
        "aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404");
    assertThrows(MalformedResourceException.class,
        () -> new AuthorizationV4QueryParser(parameters).parseSignature());

    // Empty AWS region
    parameters.put("X-Amz-Credential",
        "AKIAIOSFODNN7EXAMPLE%2F" + CREDENTIAL_DATE + "%2F%2Fs3%2Faws4_request");
    assertThrows(MalformedResourceException.class,
        () -> new AuthorizationV4QueryParser(parameters).parseSignature());

    // Empty AWS request
    parameters.put("X-Amz-Credential",
        "AKIAIOSFODNN7EXAMPLE%2F" + CREDENTIAL_DATE + "%2Fus-east-1%2Fs3%2F");
    assertThrows(MalformedResourceException.class,
        () -> new AuthorizationV4QueryParser(parameters).parseSignature());

    // Invalid aws request
    parameters.put("X-Amz-Credential",
        "AKIAIOSFODNN7EXAMPLE%2F" + CREDENTIAL_DATE + "%2Fus-east-1%2Fs3%2Faws_request");
    assertThrows(MalformedResourceException.class,
        () -> new AuthorizationV4QueryParser(parameters).parseSignature());

    // Empty aws service
    parameters.put("X-Amz-Credential",
        "AKIAIOSFODNN7EXAMPLE%2F" + CREDENTIAL_DATE + "%2Fus-east-1%2F%2Faws4_request");
    assertThrows(MalformedResourceException.class,
        () -> new AuthorizationV4QueryParser(parameters).parseSignature());

    // Empty date
    parameters.put("X-Amz-Credential",
        "AKIAIOSFODNN7EXAMPLE%2F%2Fus-east-1%2Fs3%2Faws4_request");
    assertThrows(MalformedResourceException.class,
        () -> new AuthorizationV4QueryParser(parameters).parseSignature());

    // Invalid date format
    parameters.put("X-Amz-Credential",
        "AKIAIOSFODNN7EXAMPLE%2F2013-05-24%2F"
            + "us-east-1%2Fs3%2Faws4_request");
    assertThrows(MalformedResourceException.class,
        () -> new AuthorizationV4QueryParser(parameters).parseSignature());

    // No URL encoding
    parameters.put("X-Amz-Credential",
        "AKIAIOSFODNN7EXAMPLE/" + CREDENTIAL_DATE + "/us-east-1/s3/aws4_request");
    assertThrows(MalformedResourceException.class,
        () -> new AuthorizationV4QueryParser(parameters).parseSignature());
  }

  @Test
  public void testInvalidSignedHeaders() throws Exception {

    // Missing Signed Headers
    Map<String, String> parameters = new HashMap<>();
    parameters.put("X-Amz-Algorithm", "AWS4-HMAC-SHA256");
    parameters.put("X-Amz-Credential",
        "AKIAIOSFODNN7EXAMPLE%2F" + CREDENTIAL_DATE
            + "%2Fus-east-1%2Fs3%2Faws4_request");
    parameters.put("X-Amz-Date", DATETIME);
    parameters.put("X-Amz-Expires", "10000");
    parameters.put("X-Amz-Signature",
        "aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404");
    assertThrows(MalformedResourceException.class,
        () -> new AuthorizationV4QueryParser(parameters).parseSignature());

    // Empty Signed Headers
    parameters.put("X-Amz-SignedHeaders", "");
    assertThrows(MalformedResourceException.class,
        () -> new AuthorizationV4QueryParser(parameters).parseSignature());
  }

  @Test
  public void testInvalidSignature() throws Exception {

    // Empty Signature
    Map<String, String> parameters = new HashMap<>();
    parameters.put("X-Amz-Algorithm", "AWS4-HMAC-SHA256");
    parameters.put("X-Amz-Credential",
        "AKIAIOSFODNN7EXAMPLE%2F" + CREDENTIAL_DATE
            + "%2Fus-east-1%2Fs3%2Faws4_request");
    parameters.put("X-Amz-Date", DATETIME);
    parameters.put("X-Amz-Expires", "10000");
    parameters.put("X-Amz-SignedHeaders", "host");
    parameters.put("X-Amz-Signature", "");
    assertThrows(MalformedResourceException.class,
        () -> new AuthorizationV4QueryParser(parameters).parseSignature());

    // Invalid Signature
    parameters.put("X-Amz-Signature",
        "aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404%");
    assertThrows(MalformedResourceException.class,
        () -> new AuthorizationV4QueryParser(parameters).parseSignature());
  }

  @Test
  public void testCredentialDateMismatch() {
    Map<String, String> parameters = new HashMap<>();
    parameters.put("X-Amz-Algorithm", "AWS4-HMAC-SHA256");
    parameters.put("X-Amz-Credential",
        "AKIAIOSFODNN7EXAMPLE%2F20130524%2Fus-east-1%2Fs3%2Faws4_request");
    parameters.put("X-Amz-Date", DATETIME);
    parameters.put("X-Amz-Expires", "10000");
    parameters.put("X-Amz-SignedHeaders", "host");
    parameters.put("X-Amz-Signature",
        "aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404");
    MalformedResourceException ex = assertThrows(MalformedResourceException.class,
        () -> new AuthorizationV4QueryParser(parameters).parseSignature());
    assertEquals(MALFORMED_CREDENTIAL_DATE, ex.getErrorCode());
  }

  /**
   * Based on <a href="https://docs.aws.amazon.com
   * /AmazonS3/latest/API/sigv4-query-string-auth.html">AWS example</a>.
   */
  @Test
  public void testWithAWSExample() throws Exception {

    Map<String, String> queryParams = new HashMap<>();

    queryParams.put("X-Amz-Algorithm", "AWS4-HMAC-SHA256");
    queryParams.put("X-Amz-Credential",
        "AKIAIOSFODNN7EXAMPLE/" + CREDENTIAL_DATE + "/us-east-1/s3/aws4_request");
    queryParams.put("X-Amz-Date", DATETIME);
    queryParams.put("X-Amz-Expires", "86400");
    queryParams.put("X-Amz-SignedHeaders", "host");
    queryParams.put("X-Amz-Signature",
        "aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404");

    String canonicalRequest = "GET\n"
        + "/test.txt\n"
        + "X-Amz-Algorithm=AWS4-HMAC-SHA256&"
        + "X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F" + CREDENTIAL_DATE + "%2F"
        + "us-east-1%2Fs3%2Faws4_request&X-Amz-Date=" + DATETIME
        + "&X-Amz-Expires=86400&X-Amz-SignedHeaders=host\n"
        + "host:localhost\n"
        + "\n"
        + "host\n"
        + "UNSIGNED-PAYLOAD";

    AuthorizationV4QueryParser parser =
        new AuthorizationV4QueryParser(queryParams) {
          @Override
          protected void validateDateAndExpires() {
            //noop
          }
        };

    final SignatureInfo signatureInfo = parser.parseSignature();
    signatureInfo.setUnfilteredURI("/test.txt");

    LowerCaseKeyStringMap headers = new LowerCaseKeyStringMap();
    headers.put("host", "localhost");

    final String stringToSign =
        StringToSignProducer.createSignatureBase(signatureInfo, "GET",
            headers, queryParams);

    MessageDigest md = MessageDigest.getInstance("SHA-256");
    md.update(canonicalRequest.getBytes(StandardCharsets.UTF_8));

    assertEquals("AWS4-HMAC-SHA256\n"
        + DATETIME + "\n"
        + CREDENTIAL_DATE + "/us-east-1/s3/aws4_request\n"
        + Hex.encodeHexString(md.digest()),
        stringToSign);
  }

  @Test
  public void testPresignedExpiryBoundaryFutureSkewAndMalformedExpires() throws Exception {
    Map<String, String> params = new HashMap<>();
    params.put("X-Amz-Algorithm", "AWS4-HMAC-SHA256");
    params.put("X-Amz-Credential", "admin/20261230/us-east-1/s3/aws4_request");
    params.put("X-Amz-Date", "20261230T000000Z");
    params.put("X-Amz-Expires", "60");
    params.put("X-Amz-SignedHeaders", "host");
    params.put("X-Amz-Signature",
        "aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404");

    Clock oneSecBeforeExpiry = Clock.fixed(Instant.parse("2026-12-30T00:00:59Z"), ZoneOffset.UTC);
    assertEquals("admin", new AuthorizationV4QueryParser(params, oneSecBeforeExpiry).parseSignature().getAwsAccessId());

    Clock atExactExpiry = Clock.fixed(Instant.parse("2026-12-30T00:01:00Z"), ZoneOffset.UTC);
    assertThrows(AccessDeniedResourceException.class,
        () -> new AuthorizationV4QueryParser(params, atExactExpiry).parseSignature());

    Clock tooFarInPastForFutureSignedUrl = Clock.fixed(Instant.parse("2026-12-29T23:44:59Z"), ZoneOffset.UTC);
    MalformedResourceException futureSkew = assertThrows(MalformedResourceException.class,
        () -> new AuthorizationV4QueryParser(params, tooFarInPastForFutureSignedUrl).parseSignature());
    assertEquals(REQUEST_TIME_TOO_SKEWED, futureSkew.getErrorCode());

    for (String badExpires : new String[]{"abc", "+60", "99999999999999999999999"}) {
      Map<String, String> bad = new HashMap<>(params);
      bad.put("X-Amz-Expires", badExpires);
      MalformedResourceException ex = assertThrows(MalformedResourceException.class,
          () -> new AuthorizationV4QueryParser(bad, oneSecBeforeExpiry).parseSignature());
      assertEquals(AUTHORIZATION_QUERY_PARAMETERS_ERROR, ex.getErrorCode());
    }

    Map<String, String> missingCred = new HashMap<>(params);
    missingCred.remove("X-Amz-Credential");
    MalformedResourceException missingCredEx = assertThrows(MalformedResourceException.class,
        () -> new AuthorizationV4QueryParser(missingCred, oneSecBeforeExpiry).parseSignature());
    assertEquals(AUTHORIZATION_QUERY_PARAMETERS_ERROR, missingCredEx.getErrorCode());
  }

}
