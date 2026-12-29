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

import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.assertErrorResponse;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.ACCESS_DENIED;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.AUTHORIZATION_QUERY_PARAMETERS_ERROR;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INTERNAL_ERROR;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INVALID_ACCESS_KEY_ID;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.MALFORMED_HEADER;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.SIGNATURE_DOES_NOT_MATCH;
import static org.apache.hadoop.ozone.s3.signature.SignatureTestUtils.chunkSignature;
import static org.apache.hadoop.ozone.s3.signature.SignatureTestUtils.hmac;
import static org.apache.hadoop.ozone.s3.signature.SignatureTestUtils.sha256Hex;
import static org.apache.hadoop.ozone.s3.signature.SignatureTestUtils.signingKey;
import static org.apache.hadoop.ozone.s3.util.S3Consts.STREAMING_AWS4_HMAC_SHA256_PAYLOAD;
import static org.apache.hadoop.ozone.s3.util.S3Consts.UNSIGNED_PAYLOAD;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import java.nio.charset.StandardCharsets;
import java.util.Locale;
import org.apache.commons.codec.binary.Hex;
import org.apache.hadoop.ozone.s3.signature.SignatureInfo.Version;
import org.junit.jupiter.api.Test;

/**
 * Unit tests for {@link LocalS3AuthVerifier} and {@link VerifiedLocalS3Request}.
 */
public class TestLocalS3AuthVerifier {

  private static final String ACCESS_KEY = "local-admin";
  private static final String SECRET_KEY = "canary-secret-never-log-12345";
  private static final String REGION = "eu-west-1";
  private static final String DATE = "20261230";
  private static final String DATE_TIME = DATE + "T010203Z";
  private static final String SCOPE = DATE + "/" + REGION + "/s3/aws4_request";

  private final LocalS3AuthVerifier verifier = new LocalS3AuthVerifier(ACCESS_KEY, SECRET_KEY, REGION);

  @Test
  public void toStringNeverExposesSecretKey() {
    assertFalse(verifier.toString().contains(SECRET_KEY));
  }

  @Test
  public void verifiesValidHeaderRequestAndUpperCaseSignatureAndStreamingChunks() throws Exception {
    String stringToSign = "AWS4-HMAC-SHA256\n" + DATE_TIME + "\n" + SCOPE + "\n"
        + sha256Hex("canonical".getBytes(StandardCharsets.UTF_8), 0, 9);
    byte[] key = signingKey(SECRET_KEY, DATE, REGION, "s3");
    String sigUpper = Hex.encodeHexString(hmac(key, stringToSign)).toUpperCase(Locale.ROOT);

    SignatureInfo info = new SignatureInfo.Builder(Version.V4)
        .setAwsAccessId(ACCESS_KEY)
        .setDate(DATE)
        .setDateTime(DATE_TIME)
        .setCredentialScope(SCOPE)
        .setService("s3")
        .setSignPayload(true)
        .setPayloadHash(STREAMING_AWS4_HMAC_SHA256_PAYLOAD)
        .setSignature(sigUpper)
        .setStringToSign(stringToSign)
        .build();

    verifier.verifyPreCanonicalization(info, STREAMING_AWS4_HMAC_SHA256_PAYLOAD, "/bucket/key");
    VerifiedLocalS3Request verified = verifier.verifySignature(info, "/bucket/key");
    assertNotNull(verified);
    assertFalse(verified.toString().contains(SECRET_KEY));

    ChunksValidator validator = verified.createChunkValidator("/bucket/key");
    byte[] chunk = "hello-chunk".getBytes(StandardCharsets.UTF_8);
    String expectedChunkSig = chunkSignature(key, DATE_TIME, SCOPE, sigUpper.toLowerCase(Locale.ROOT), chunk);
    validator.validateChunk(expectedChunkSig, sha256Hex(chunk, 0, chunk.length));

    assertErrorResponse(SIGNATURE_DOES_NOT_MATCH,
        () -> validator.validateChunk(
            "0000000000000000000000000000000000000000000000000000000000000000",
            sha256Hex(new byte[0], 0, 0)));
  }

  @Test
  public void nonStreamingVerifiedRequestDoesNotRetainDerivedSigningKey() throws Exception {
    String stringToSign = "AWS4-HMAC-SHA256\n" + DATE_TIME + "\n" + SCOPE + "\n"
        + sha256Hex("canonical".getBytes(StandardCharsets.UTF_8), 0, 9);
    byte[] key = signingKey(SECRET_KEY, DATE, REGION, "s3");
    String sig = Hex.encodeHexString(hmac(key, stringToSign));

    SignatureInfo info = new SignatureInfo.Builder(Version.V4)
        .setAwsAccessId(ACCESS_KEY)
        .setDate(DATE)
        .setDateTime(DATE_TIME)
        .setCredentialScope(SCOPE)
        .setService("s3")
        .setSignPayload(true)
        .setPayloadHash(UNSIGNED_PAYLOAD)
        .setSignature(sig)
        .setStringToSign(stringToSign)
        .build();

    VerifiedLocalS3Request verified = verifier.verifySignature(info, "/bucket/key");
    assertErrorResponse(INTERNAL_ERROR, () -> verified.createChunkValidator("/bucket/key"));
  }

  @Test
  public void rejectsMissingAuthV2SessionTokenWrongKeyWrongRegionWrongServiceAndBadSig() {
    SignatureInfo none = new SignatureInfo.Builder(Version.NONE).setService("s3").build();
    assertErrorResponse(ACCESS_DENIED, () -> verifier.verifyPreCanonicalization(none, null, "/"));

    SignatureInfo v2 = new SignatureInfo.Builder(Version.V2).setService("s3").build();
    assertErrorResponse(ACCESS_DENIED, () -> verifier.verifyPreCanonicalization(v2, null, "/"));

    SignatureInfo withToken = baseValidInfo(true).setSessionToken("sts-token").build();
    assertErrorResponse(ACCESS_DENIED, () -> verifier.verifyPreCanonicalization(withToken, UNSIGNED_PAYLOAD, "/"));

    SignatureInfo wrongAccessKey = baseValidInfo(true).setAwsAccessId("wrong-user").build();
    assertErrorResponse(INVALID_ACCESS_KEY_ID,
        () -> verifier.verifyPreCanonicalization(wrongAccessKey, UNSIGNED_PAYLOAD, "/"));

    SignatureInfo wrongRegionHeader = baseValidInfo(true)
        .setCredentialScope(DATE + "/us-east-1/s3/aws4_request").build();
    assertErrorResponse(MALFORMED_HEADER,
        () -> verifier.verifyPreCanonicalization(wrongRegionHeader, UNSIGNED_PAYLOAD, "/"));

    SignatureInfo wrongRegionQuery = baseValidInfo(false)
        .setCredentialScope(DATE + "/us-east-1/s3/aws4_request").build();
    assertErrorResponse(AUTHORIZATION_QUERY_PARAMETERS_ERROR,
        () -> verifier.verifyPreCanonicalization(wrongRegionQuery, null, "/"));

    SignatureInfo wrongServiceHeader = baseValidInfo(true)
        .setCredentialScope(DATE + "/" + REGION + "/sts/aws4_request").setService("sts").build();
    assertErrorResponse(MALFORMED_HEADER,
        () -> verifier.verifyPreCanonicalization(wrongServiceHeader, UNSIGNED_PAYLOAD, "/"));

    SignatureInfo presignedStreaming = baseValidInfo(false).build();
    assertErrorResponse(AUTHORIZATION_QUERY_PARAMETERS_ERROR,
        () -> verifier.verifyPreCanonicalization(presignedStreaming, STREAMING_AWS4_HMAC_SHA256_PAYLOAD, "/"));

    SignatureInfo wrongSig = baseValidInfo(true)
        .setSignature("0000000000000000000000000000000000000000000000000000000000000000")
        .setStringToSign("AWS4-HMAC-SHA256\n" + DATE_TIME + "\n" + SCOPE + "\n"
            + sha256Hex("x".getBytes(StandardCharsets.UTF_8), 0, 1))
        .build();
    assertErrorResponse(SIGNATURE_DOES_NOT_MATCH, () -> verifier.verifySignature(wrongSig, "/"));

    SignatureInfo shortSig = baseValidInfo(true)
        .setSignature("0123456789abcdef")
        .setStringToSign("AWS4-HMAC-SHA256\n" + DATE_TIME + "\n" + SCOPE + "\n"
            + sha256Hex("x".getBytes(StandardCharsets.UTF_8), 0, 1))
        .build();
    assertErrorResponse(SIGNATURE_DOES_NOT_MATCH, () -> verifier.verifySignature(shortSig, "/"));
  }

  private static SignatureInfo.Builder baseValidInfo(boolean headerAuth) {
    return new SignatureInfo.Builder(Version.V4)
        .setAwsAccessId(ACCESS_KEY)
        .setDate(DATE)
        .setDateTime(DATE_TIME)
        .setCredentialScope(SCOPE)
        .setService("s3")
        .setSignPayload(headerAuth)
        .setPayloadHash(UNSIGNED_PAYLOAD);
  }
}
