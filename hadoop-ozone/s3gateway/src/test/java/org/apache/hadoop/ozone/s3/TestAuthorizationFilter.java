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

import static java.net.HttpURLConnection.HTTP_BAD_REQUEST;
import static java.net.HttpURLConnection.HTTP_FORBIDDEN;
import static java.net.HttpURLConnection.HTTP_INTERNAL_ERROR;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.ACCESS_DENIED;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.MALFORMED_CREDENTIAL_DATE;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.PAYLOAD_TOO_LARGE;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.REQUEST_TIME_TOO_SKEWED;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.S3_AUTHINFO_CREATION_ERROR;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.SIGNATURE_DOES_NOT_MATCH;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.X_AMZ_CONTENT_SHA256_MISMATCH;
import static org.apache.hadoop.ozone.s3.signature.AWSSignatureProcessor.DATE_FORMATTER;
import static org.apache.hadoop.ozone.s3.signature.SignatureParser.AUTHORIZATION_HEADER;
import static org.apache.hadoop.ozone.s3.signature.SignatureProcessor.CONTENT_MD5;
import static org.apache.hadoop.ozone.s3.signature.SignatureProcessor.CONTENT_TYPE;
import static org.apache.hadoop.ozone.s3.signature.SignatureProcessor.HOST_HEADER;
import static org.apache.hadoop.ozone.s3.signature.SignatureTestUtils.hmac;
import static org.apache.hadoop.ozone.s3.signature.SignatureTestUtils.sha256Hex;
import static org.apache.hadoop.ozone.s3.signature.SignatureTestUtils.signingKey;
import static org.apache.hadoop.ozone.s3.signature.StringToSignProducer.X_AMAZ_DATE;
import static org.apache.hadoop.ozone.s3.util.S3Consts.X_AMZ_CONTENT_SHA256;
import static org.apache.hadoop.ozone.s3sts.S3STSConfigKeys.OZONE_S3G_STS_PAYLOAD_HASH_MAX_VALUE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.params.provider.Arguments.arguments;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.stream.Stream;
import javax.servlet.ServletContext;
import javax.ws.rs.WebApplicationException;
import javax.ws.rs.container.ContainerRequestContext;
import javax.ws.rs.core.MultivaluedHashMap;
import javax.ws.rs.core.MultivaluedMap;
import javax.ws.rs.core.UriInfo;
import org.apache.commons.codec.binary.Hex;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.ozone.OzoneConfigKeys;
import org.apache.hadoop.ozone.s3.exception.OS3Exception;
import org.apache.hadoop.ozone.s3.signature.AWSSignatureProcessor;
import org.apache.hadoop.ozone.s3.signature.LocalS3AuthVerifier;
import org.apache.hadoop.ozone.s3.signature.SignatureInfo;
import org.apache.hadoop.ozone.s3.signature.StringToSignProducer;
import org.apache.hadoop.ozone.s3.signature.VerifiedLocalS3Request;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * This class test string to sign generation.
 */
public class TestAuthorizationFilter {

  private AuthorizationFilter authorizationFilter = new AuthorizationFilter();

  private static final String DATETIME = StringToSignProducer.TIME_FORMATTER.
      format(LocalDateTime.now(ZoneOffset.UTC));

  private static final String CURDATE =
      DATE_FORMATTER.format(LocalDate.now(ZoneOffset.UTC));
  private static final String MISMATCHED_CREDENTIAL_DATE =
      DATE_FORMATTER.format(LocalDate.now(ZoneOffset.UTC).minusDays(1));

  private static Stream<Arguments>testAuthFilterFailuresInput() {
    String staleCredentialDate = "20190221";
    String staleDateTime = staleCredentialDate + "T002037Z";
    return Stream.of(
        arguments(
            "GET",
            "AWS4-HMAC-SHA256 Credential=testuser1/" + staleCredentialDate
                + "/us-west-1/s3/aws4_request, SignedHeaders=content-md5;host;"
                + "x-amz-content-sha256;x-amz-date, "
                + "Signature"
                + "=56ec73ba1974f8feda8365c3caef89c5d4a688d5f9baccf47"
                + "65f46a14cd745ad",
            "Zi68x2nPDDXv5qfDC+ZWTg==",
            "s3g:9878",
            "e2bd43f11c97cde3465e0e8d1aad77af7ec7aa2ed8e213cd0e24"
                + "1e28375860c6",
            staleDateTime,
            "",
            "/",
            HTTP_FORBIDDEN,
            REQUEST_TIME_TOO_SKEWED.getErrorMessage()
        ),
        arguments(
            "GET",
            "AWS4-HMAC-SHA256 "
                + "Credential=AKIDEXAMPLE/" + staleCredentialDate
                + "/us-east-1/iam/aws4_request,"
                + " SignedHeaders=content-type;host;x-amz-date, "
                + "Signature="
                + "5d672d79c15b13162d9279b0855cfba6789a8edb4c82c400"
                + "e06b5924a6f2b5d7",
            "",
            "iam.amazonaws.com",
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            staleDateTime,
            "application/x-www-form-urlencoded; charset=utf-8",
            "",
            HTTP_FORBIDDEN,
            REQUEST_TIME_TOO_SKEWED.getErrorMessage()
        ),
        arguments(
            "GET",
            "AWS4-HMAC-SHA256 Credential=testuser1/" + MISMATCHED_CREDENTIAL_DATE
                + "/us-east-1/s3/aws4_request, SignedHeaders=content-md5;host;"
                + "x-amz-content-sha256;x-amz-date, "
                + "Signature"
                + "=56ec73ba1974f8feda8365c3caef89c5d4a688d5f9baccf47"
                + "65f46a14cd745ad",
            "Zi68x2nPDDXv5qfDC+ZWTg==",
            "s3g:9878",
            "e2bd43f11c97cde3465e0e8d1aad77af7ec7aa2ed8e213cd0e24"
                + "1e28375860c6",
            DATETIME,
            "",
            "/",
            HTTP_BAD_REQUEST,
            MALFORMED_CREDENTIAL_DATE.getErrorMessage()
        ),
        arguments(null, null, null, null, null, null, null, null,
            HTTP_FORBIDDEN,
            S3_AUTHINFO_CREATION_ERROR.getErrorMessage()),
        arguments(null, "", null, null, null, null, null, null,
            HTTP_FORBIDDEN,
            S3_AUTHINFO_CREATION_ERROR.getErrorMessage()),
        // AWS V2 signature
        arguments(
            "GET",
            "AWS AKIDEXAMPLE:St7bHPOdkmsX/GITGe98rOQiUCg=",
            "",
            "s3g:9878",
            "",
            "Wed, 22 Mar 2023 17:00:06 +0000",
            "application/octet-stream",
            "/",
            HTTP_FORBIDDEN,
            S3_AUTHINFO_CREATION_ERROR.getErrorMessage()
        ),
        // Too huge payload for signature V4 of STS request
        arguments(
            "POST",
            "AWS4-HMAC-SHA256 Credential=testuser1/" + CURDATE +
            "/us-east-1/sts/aws4_request, " +
                "SignedHeaders=content-type;host;" +
                "x-amz-date, " +
                "Signature" +
                "=56ec73ba1974f8feda8365c3caef89c5d4a688d5f9baccf47" +
                "65f46a14cd745ad",
            "Content-SHA",
            "s3g:9880",
            "Content-SHA",
            DATETIME,
            "application/x-www-form-urlencoded; charset=utf-8",
            "/",
            HTTP_BAD_REQUEST,
            PAYLOAD_TOO_LARGE.getErrorMessage()
        )
    );
  }

  @SuppressWarnings("checkstyle:ParameterNumber")
  @ParameterizedTest
  @MethodSource("testAuthFilterFailuresInput")
  void testAuthFilterFailures(
      String method, String authHeader, String contentMd5,
      String host, String amzContentSha256, String date, String contentType,
      String path, int expectedStatus, String expectedErrorMsg
  ) throws Exception {
    try {
      ContainerRequestContext context = setupContext(method, authHeader,
          contentMd5, host, amzContentSha256, date, contentType, path);

      byte[] payloadBytes = new byte[OZONE_S3G_STS_PAYLOAD_HASH_MAX_VALUE + 1];
      InputStream payLoadStream = new ByteArrayInputStream(payloadBytes);
      when(context.getEntityStream()).thenReturn(payLoadStream);

      AWSSignatureProcessor awsSignatureProcessor = new AWSSignatureProcessor();
      awsSignatureProcessor.setContext(context);

      SignatureInfo signatureInfo = new SignatureInfo();

      authorizationFilter.setSignatureParser(awsSignatureProcessor);
      authorizationFilter.setSignatureInfo(signatureInfo);

      authorizationFilter.filter(context);
      if ("".equals(authHeader)) {
        fail("Empty AuthHeader must fail");
      }
    } catch (WebApplicationException ex) {
      assertEquals(expectedStatus, ex.getResponse().getStatus());
      assertEquals(expectedErrorMsg, ex.getMessage());
    }
  }

  private static Stream<Arguments>testAuthFilterInput() {
    return Stream.of(
        // Path style URI
        arguments(
            "GET",
            "AWS4-HMAC-SHA256 Credential=testuser1/" + CURDATE +
                "/us-east-1/s3/aws4_request, " +
                "SignedHeaders=host;x-amz-content-sha256;" +
                "x-amz-date, " +
                "Signature" +
                "=56ec73ba1974f8feda8365c3caef89c5d4a688d5f9baccf47" +
                "65f46a14cd745ad",
            "Content-SHA",
            "s3g:9878",
            "Content-SHA",
            DATETIME,
            "",
            "/bucket1/key1"
        ),
        // Virtual style URI
        arguments(
            "GET",
            "AWS4-HMAC-SHA256 Credential=testuser1/" + CURDATE +
                "/us-east-1/s3/aws4_request, " +
                "SignedHeaders=host;x-amz-content-sha256;" +
                "x-amz-date, " +
                "Signature" +
                "=56ec73ba1974f8feda8365c3caef89c5d4a688d5f9baccf47" +
                "65f46a14cd745ad",
            "Content-SHA",
            "bucket1.s3g.internal:9878",
            "Content-SHA",
            DATETIME,
            "",
            "/key1"
        )
    );
  }

  @SuppressWarnings("checkstyle:ParameterNumber")
  @ParameterizedTest
  @MethodSource("testAuthFilterInput")
  void testAuthFilter(
      String method, String authHeader, String contentMd5,
      String host, String amzContentSha256, String date, String contentType,
      String path
  ) throws Exception {
    ContainerRequestContext context = setupContext(method, authHeader,
        contentMd5, host, amzContentSha256, date, contentType, path);

    AWSSignatureProcessor awsSignatureProcessor = new AWSSignatureProcessor();
    awsSignatureProcessor.setContext(context);

    SignatureInfo signatureInfo = new SignatureInfo();

    authorizationFilter.setSignatureParser(awsSignatureProcessor);
    authorizationFilter.setSignatureInfo(signatureInfo);

    authorizationFilter.filter(context);

    if (path.startsWith("/secret")) {
      assertNull(authorizationFilter.getSignatureInfo().getUnfilteredURI());

      assertNull(authorizationFilter.getSignatureInfo().getStringToSign());
    } else {
      String canonicalRequest = method + "\n"
          + path + "\n"
          + "\n"
          + "host:" + host + "\nx-amz-content-sha256:" + amzContentSha256 +
          "\n"
          + "x-amz-date:" + DATETIME + "\n"
          + "\n"
          + "host;x-amz-content-sha256;x-amz-date\n"
          + amzContentSha256;

      MessageDigest md = MessageDigest.getInstance("SHA-256");
      md.update(canonicalRequest.getBytes(StandardCharsets.UTF_8));

      String expectedStrToSign = "AWS4-HMAC-SHA256\n"
          + DATETIME + "\n"
          + CURDATE + "/us-east-1/s3/aws4_request\n"
          + Hex.encodeHexString(md.digest());

      assertEquals(path,
          authorizationFilter.getSignatureInfo().getUnfilteredURI(),
          "Unfiltered URI is not preserved");

      assertEquals(expectedStrToSign,
          authorizationFilter.getSignatureInfo().getStringToSign(),
          "String to sign is invalid");
    }
  }

  @SuppressWarnings("checkstyle:ParameterNumber")
  private ContainerRequestContext setupContext(
      String method, String authHeader, String contentMd5,
      String host, String amzContentSha256, String date, String contentType,
      String path) throws URISyntaxException {
    MultivaluedMap<String, String> headerMap = new MultivaluedHashMap<>();
    MultivaluedMap<String, String> queryMap = new MultivaluedHashMap<>();
    MultivaluedMap<String, String> pathParamsMap = new MultivaluedHashMap<>();

    System.err.println("Testing: " + authHeader);
    headerMap.putSingle(AUTHORIZATION_HEADER, authHeader);
    headerMap.putSingle(CONTENT_MD5, contentMd5);
    headerMap.putSingle(HOST_HEADER, host);
    headerMap.putSingle(X_AMZ_CONTENT_SHA256, amzContentSha256);
    headerMap.putSingle(X_AMAZ_DATE, date);
    headerMap.putSingle(CONTENT_TYPE, contentType);

    UriInfo uriInfo = mock(UriInfo.class);
    ContainerRequestContext context = mock(
        ContainerRequestContext.class);
    when(uriInfo.getQueryParameters()).thenReturn(queryMap);
    when(uriInfo.getRequestUri()).thenReturn(
        new URI("http://" + host + path));

    when(context.getMethod()).thenReturn(method);
    when(context.getUriInfo()).thenReturn(uriInfo);
    when(context.getHeaders()).thenReturn(headerMap);
    when(context.getHeaderString(AUTHORIZATION_HEADER))
        .thenReturn(authHeader);
    when(context.getUriInfo().getQueryParameters())
        .thenReturn(queryMap);
    when(context.getUriInfo().getPathParameters())
        .thenReturn(pathParamsMap);

    return context;
  }

  @Test
  void testLocalAuthVerifierEnforcesSigV4AndBoundedXmlBodyHashAndFailsClosedInSecureMode() throws Exception {
    byte[] xmlBody = "<Delete><Object><Key>a</Key></Object></Delete>".getBytes(StandardCharsets.UTF_8);
    String bodySha256 = sha256Hex(xmlBody, 0, xmlBody.length);
    String scope = CURDATE + "/us-east-1/s3/aws4_request";
    String canonicalRequest = "POST\n/bucket1\ndelete=\n"
        + "host:localhost:9878\nx-amz-content-sha256:" + bodySha256 + "\nx-amz-date:" + DATETIME + "\n\n"
        + "host;x-amz-content-sha256;x-amz-date\n"
        + bodySha256;
    String stringToSign = "AWS4-HMAC-SHA256\n" + DATETIME + "\n" + scope + "\n"
        + StringToSignProducer.hash(canonicalRequest);
    String validSig = Hex.encodeHexString(hmac(signingKey("s3cret!", CURDATE, "us-east-1", "s3"), stringToSign));
    String authHeader = "AWS4-HMAC-SHA256 Credential=localadmin/" + scope
        + ", SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=" + validSig;

    LocalS3AuthVerifier verifier = new LocalS3AuthVerifier("localadmin", "s3cret!", "us-east-1");
    ContainerRequestContext validContext = setupContext("POST", authHeader, "", "localhost:9878",
        bodySha256, DATETIME, "application/xml", "/bucket1?delete");
    when(validContext.getHeaderString(X_AMZ_CONTENT_SHA256)).thenReturn(bodySha256);
    when(validContext.getEntityStream()).thenReturn(new ByteArrayInputStream(xmlBody));

    AuthorizationFilter filter = new AuthorizationFilter();
    AWSSignatureProcessor processor = new AWSSignatureProcessor();
    processor.setContext(validContext);
    filter.setSignatureParser(processor);
    filter.setSignatureInfo(new SignatureInfo());
    filter.setLocalAuthVerifier(verifier);
    filter.filter(validContext);
    verify(validContext).setProperty(eq(VerifiedLocalS3Request.REQUEST_PROPERTY), any(VerifiedLocalS3Request.class));

    // Tampered XML body must fail with 400 XAmzContentSHA256Mismatch before endpoint dispatch.
    ContainerRequestContext tamperedBody = setupContext("POST", authHeader, "", "localhost:9878",
        bodySha256, DATETIME, "application/xml", "/bucket1?delete");
    when(tamperedBody.getHeaderString(X_AMZ_CONTENT_SHA256)).thenReturn(bodySha256);
    when(tamperedBody.getEntityStream()).thenReturn(
        new ByteArrayInputStream("<Delete><Object><Key>b</Key></Object></Delete>".getBytes(StandardCharsets.UTF_8)));
    AWSSignatureProcessor tamperedProcessor = new AWSSignatureProcessor();
    tamperedProcessor.setContext(tamperedBody);
    filter.setSignatureParser(tamperedProcessor);
    filter.setSignatureInfo(new SignatureInfo());
    WebApplicationException bodyEx = assertThrows(WebApplicationException.class, () -> filter.filter(tamperedBody));
    assertEquals(HTTP_BAD_REQUEST, bodyEx.getResponse().getStatus());
    assertEquals(X_AMZ_CONTENT_SHA256_MISMATCH.getErrorMessage(), bodyEx.getMessage());

    // Wrong secret fails with 403 SignatureDoesNotMatch.
    filter.setLocalAuthVerifier(new LocalS3AuthVerifier("localadmin", "other-secret", "us-east-1"));
    filter.setSignatureParser(processor);
    filter.setSignatureInfo(new SignatureInfo());
    WebApplicationException sigEx = assertThrows(WebApplicationException.class, () -> filter.filter(validContext));
    assertEquals(HTTP_FORBIDDEN, sigEx.getResponse().getStatus());
    assertEquals(SIGNATURE_DOES_NOT_MATCH.getErrorMessage(), sigEx.getMessage());

    // Missing auth in local mode fails with 403 AccessDenied.
    ContainerRequestContext unauthContext = setupContext("GET", null, null, "localhost:9878",
        null, null, null, "/bucket1");
    AWSSignatureProcessor unauthProcessor = new AWSSignatureProcessor();
    unauthProcessor.setContext(unauthContext);
    filter.setLocalAuthVerifier(verifier);
    filter.setSignatureParser(unauthProcessor);
    filter.setSignatureInfo(new SignatureInfo());
    WebApplicationException unauthEx = assertThrows(WebApplicationException.class, () -> filter.filter(unauthContext));
    assertEquals(HTTP_FORBIDDEN, unauthEx.getResponse().getStatus());
    assertEquals(ACCESS_DENIED.getErrorMessage(), unauthEx.getMessage());

    // Fail-closed guard: local verifier must never execute when ozone.security.enabled=true.
    OzoneConfiguration secureConf = new OzoneConfiguration();
    secureConf.setBoolean(OzoneConfigKeys.OZONE_SECURITY_ENABLED_KEY, true);
    OzoneConfigurationHolder.resetConfiguration();
    OzoneConfigurationHolder.setConfiguration(secureConf);
    try {
      filter.setSignatureParser(processor);
      filter.setSignatureInfo(new SignatureInfo());
      WebApplicationException secEx = assertThrows(WebApplicationException.class, () -> filter.filter(validContext));
      assertEquals(HTTP_INTERNAL_ERROR, secEx.getResponse().getStatus());
    } finally {
      OzoneConfigurationHolder.resetConfiguration();
    }
  }

  @Test
  void testLocalAuthRejectsOversizeControlPayloadsAndMissingRequiredVerifier() throws Exception {
    LocalS3AuthVerifier verifier = new LocalS3AuthVerifier("localadmin", "s3cret!", "us-east-1");
    String scope = CURDATE + "/us-east-1/s3/aws4_request";
    String dummySha = sha256Hex("small".getBytes(StandardCharsets.UTF_8), 0, 5);

    // Oversize POST ?delete (> 2 MiB) must be rejected with PayloadTooLarge rather than skipping verification.
    String postCanonical = "POST\n/bucket1\ndelete=\n"
        + "host:localhost:9878\nx-amz-content-sha256:" + dummySha + "\nx-amz-date:" + DATETIME + "\n\n"
        + "host;x-amz-content-sha256;x-amz-date\n" + dummySha;
    String postSig = Hex.encodeHexString(hmac(signingKey("s3cret!", CURDATE, "us-east-1", "s3"),
        "AWS4-HMAC-SHA256\n" + DATETIME + "\n" + scope + "\n" + StringToSignProducer.hash(postCanonical)));
    String postAuth = "AWS4-HMAC-SHA256 Credential=localadmin/" + scope
        + ", SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=" + postSig;

    ContainerRequestContext largePost = setupContext("POST", postAuth, "", "localhost:9878",
        dummySha, DATETIME, "application/xml", "/bucket1?delete");
    when(largePost.getHeaderString(X_AMZ_CONTENT_SHA256)).thenReturn(dummySha);
    when(largePost.getEntityStream()).thenReturn(new ByteArrayInputStream(new byte[(2 * 1024 * 1024) + 16]));
    AuthorizationFilter filter = new AuthorizationFilter();
    AWSSignatureProcessor postProc = new AWSSignatureProcessor();
    postProc.setContext(largePost);
    filter.setSignatureParser(postProc);
    filter.setSignatureInfo(new SignatureInfo());
    filter.setLocalAuthVerifier(verifier);
    WebApplicationException postEx = assertThrows(WebApplicationException.class, () -> filter.filter(largePost));
    assertEquals(HTTP_BAD_REQUEST, postEx.getResponse().getStatus());
    assertEquals(PAYLOAD_TOO_LARGE.getCode(), ((OS3Exception) postEx.getCause()).getCode());

    // Oversize control PUT /bucket1?lifecycle (> 256 KiB) must also be rejected with PayloadTooLarge.
    String putCanonical = "PUT\n/bucket1\nlifecycle=\n"
        + "host:localhost:9878\nx-amz-content-sha256:" + dummySha + "\nx-amz-date:" + DATETIME + "\n\n"
        + "host;x-amz-content-sha256;x-amz-date\n" + dummySha;
    String putSig = Hex.encodeHexString(hmac(signingKey("s3cret!", CURDATE, "us-east-1", "s3"),
        "AWS4-HMAC-SHA256\n" + DATETIME + "\n" + scope + "\n" + StringToSignProducer.hash(putCanonical)));
    String putAuth = "AWS4-HMAC-SHA256 Credential=localadmin/" + scope
        + ", SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=" + putSig;
    ContainerRequestContext largeControlPut = setupContext("PUT", putAuth, "", "localhost:9878",
        dummySha, DATETIME, "application/xml", "/bucket1?lifecycle");
    when(largeControlPut.getHeaderString(X_AMZ_CONTENT_SHA256)).thenReturn(dummySha);
    when(largeControlPut.getHeaderString("Content-Length")).thenReturn(String.valueOf(300 * 1024));
    AWSSignatureProcessor putProc = new AWSSignatureProcessor();
    putProc.setContext(largeControlPut);
    filter.setSignatureParser(putProc);
    filter.setSignatureInfo(new SignatureInfo());
    WebApplicationException putEx = assertThrows(WebApplicationException.class, () -> filter.filter(largeControlPut));
    assertEquals(HTTP_BAD_REQUEST, putEx.getResponse().getStatus());
    assertEquals(PAYLOAD_TOO_LARGE.getCode(), ((OS3Exception) putEx.getCause()).getCode());

    // Large object PUT /bucket1/big-key (> 256 KiB) passes through for S3ObjectWriteGuard streaming verification.
    String objCanonical = "PUT\n/bucket1/big-key\n\n"
        + "host:localhost:9878\nx-amz-content-sha256:" + dummySha + "\nx-amz-date:" + DATETIME + "\n\n"
        + "host;x-amz-content-sha256;x-amz-date\n" + dummySha;
    String objSig = Hex.encodeHexString(hmac(signingKey("s3cret!", CURDATE, "us-east-1", "s3"),
        "AWS4-HMAC-SHA256\n" + DATETIME + "\n" + scope + "\n" + StringToSignProducer.hash(objCanonical)));
    String objAuth = "AWS4-HMAC-SHA256 Credential=localadmin/" + scope
        + ", SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=" + objSig;
    ContainerRequestContext largeObjPut = setupContext("PUT", objAuth, "", "localhost:9878",
        dummySha, DATETIME, "application/octet-stream", "/bucket1/big-key");
    when(largeObjPut.getHeaderString(X_AMZ_CONTENT_SHA256)).thenReturn(dummySha);
    when(largeObjPut.getHeaderString("Content-Length")).thenReturn(String.valueOf(300 * 1024));
    AWSSignatureProcessor objProc = new AWSSignatureProcessor();
    objProc.setContext(largeObjPut);
    filter.setSignatureParser(objProc);
    filter.setSignatureInfo(new SignatureInfo());
    filter.filter(largeObjPut);
    verify(largeObjPut).setProperty(eq(VerifiedLocalS3Request.REQUEST_PROPERTY), any(VerifiedLocalS3Request.class));

    // Fail-closed: if LOCAL_S3_AUTH_REQUIRED_ATTRIBUTE is set without a valid verifier, reject with 500.
    AuthorizationFilter missingVerifierFilter = new AuthorizationFilter();
    ServletContext brokenCtx = mock(ServletContext.class);
    when(brokenCtx.getAttribute(S3GatewayHttpServer.LOCAL_S3_AUTH_REQUIRED_ATTRIBUTE)).thenReturn(Boolean.TRUE);
    when(brokenCtx.getAttribute(S3GatewayHttpServer.LOCAL_S3_AUTH_VERIFIER_ATTRIBUTE)).thenReturn(null);
    missingVerifierFilter.setServletContext(brokenCtx);
    missingVerifierFilter.setSignatureParser(objProc);
    missingVerifierFilter.setSignatureInfo(new SignatureInfo());
    WebApplicationException missingEx = assertThrows(WebApplicationException.class,
        () -> missingVerifierFilter.filter(largeObjPut));
    assertEquals(HTTP_INTERNAL_ERROR, missingEx.getResponse().getStatus());
  }

}
