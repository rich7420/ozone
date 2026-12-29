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
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.net.URI;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import javax.ws.rs.container.ContainerRequestContext;
import javax.ws.rs.core.MultivaluedHashMap;
import javax.ws.rs.core.MultivaluedMap;
import javax.ws.rs.core.UriInfo;
import org.apache.hadoop.ozone.s3.HeaderPreprocessor;
import org.apache.hadoop.ozone.s3.exception.S3ErrorTable;
import org.apache.hadoop.ozone.s3.signature.SignatureInfo.Version;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link AWSSignatureProcessor}.
 */
public class TestAWSSignatureProcessor {

  @Test
  public void testLowerCaseHeaderMapRemovesKeysCaseInsensitively() {
    AWSSignatureProcessor.LowerCaseKeyStringMap headers =
        new AWSSignatureProcessor.LowerCaseKeyStringMap();
    headers.put("Authorization", "AWS4-HMAC-SHA256 value");

    assertEquals("AWS4-HMAC-SHA256 value",
        headers.remove("AUTHORIZATION"));
    assertFalse(headers.containsKey("authorization"));
  }

  @Test
  public void testRestoreEmptyContentType() {
    MultivaluedMap<String, String> rawHeaders = new MultivaluedHashMap<>();
    rawHeaders.putSingle(HeaderPreprocessor.ORIGINAL_CONTENT_TYPE, "");

    AWSSignatureProcessor.LowerCaseKeyStringMap headers =
        AWSSignatureProcessor.LowerCaseKeyStringMap.fromHeaderMap(rawHeaders);

    assertTrue(headers.containsKey(HeaderPreprocessor.CONTENT_TYPE));
    assertEquals("", headers.get(HeaderPreprocessor.CONTENT_TYPE));
  }

  @Test
  public void testOutOfRangeExpiresPreSignedUrlReturns403() throws Exception {
    // A pre-signed URL whose X-Amz-Expires is out of range must be rejected
    // with 403 AccessDenied, not 400 MalformedHeader.
    MultivaluedMap<String, String> queryParams = new MultivaluedHashMap<>();
    queryParams.putSingle("X-Amz-Algorithm", "AWS4-HMAC-SHA256");
    queryParams.putSingle("X-Amz-Credential",
        "AKIAIOSFODNN7EXAMPLE%2F20130524%2Fus-east-1%2Fs3%2Faws4_request");
    queryParams.putSingle("X-Amz-Date", "20130524T000000Z");
    queryParams.putSingle("X-Amz-Expires", "604801");
    queryParams.putSingle("X-Amz-SignedHeaders", "host");
    queryParams.putSingle("X-Amz-Signature",
        "aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404");

    UriInfo uriInfo = mock(UriInfo.class);
    when(uriInfo.getQueryParameters()).thenReturn(queryParams);
    when(uriInfo.getPathParameters()).thenReturn(new MultivaluedHashMap<>());
    when(uriInfo.getPath()).thenReturn("key");
    ContainerRequestContext context = mock(ContainerRequestContext.class);
    when(context.getUriInfo()).thenReturn(uriInfo);
    when(context.getHeaders()).thenReturn(new MultivaluedHashMap<>());
    when(context.getMethod()).thenReturn("GET");

    AWSSignatureProcessor processor = new AWSSignatureProcessor();
    processor.setContext(context);

    assertErrorResponse(S3ErrorTable.ACCESS_DENIED, processor::parseSignature);
  }

  @Test
  public void testPresignedCredentialNotDoubleDecodedFromRawQuery() throws Exception {
    URI uri = new URI("http://localhost:9878/bucket/a%2Fb"
        + "?X-Amz-Algorithm=AWS4-HMAC-SHA256"
        + "&X-Amz-Credential=user%251%2B2%2F20261230%2Fus-east-1%2Fs3%2Faws4_request"
        + "&X-Amz-Date=20261230T000000Z"
        + "&X-Amz-Expires=300"
        + "&X-Amz-SignedHeaders=host"
        + "&X-Amz-Signature=0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef");
    UriInfo uriInfo = mock(UriInfo.class);
    when(uriInfo.getRequestUri()).thenReturn(uri);
    when(uriInfo.getQueryParameters()).thenReturn(new MultivaluedHashMap<>());
    when(uriInfo.getPathParameters()).thenReturn(new MultivaluedHashMap<>());
    ContainerRequestContext context = mock(ContainerRequestContext.class);
    when(context.getUriInfo()).thenReturn(uriInfo);
    when(context.getHeaders()).thenReturn(new MultivaluedHashMap<>());
    when(context.getMethod()).thenReturn("GET");

    AWSSignatureProcessor processor = new AWSSignatureProcessor();
    processor.setContext(context);
    processor.setClock(Clock.fixed(Instant.parse("2026-12-30T00:01:00Z"), ZoneOffset.UTC));

    SignatureInfo info = processor.parseSignature();
    assertEquals(Version.V4, info.getVersion());
    assertEquals("user%1+2", info.getAwsAccessId());
    assertEquals("/bucket/a%2Fb", info.getUnfilteredURI());
    assertTrue(info.isRawUnfilteredURI());
  }

  @Test
  public void testDuplicatePresignedQueryParamReturns400() throws Exception {
    URI uri = new URI("http://localhost:9878/bucket/key"
        + "?X-Amz-Algorithm=AWS4-HMAC-SHA256"
        + "&X-Amz-Credential=admin%2F20261230%2Fus-east-1%2Fs3%2Faws4_request"
        + "&X-Amz-Date=20261230T000000Z"
        + "&X-Amz-Expires=300"
        + "&X-Amz-Expires=600"
        + "&X-Amz-SignedHeaders=host"
        + "&X-Amz-Signature=0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef");
    UriInfo uriInfo = mock(UriInfo.class);
    when(uriInfo.getRequestUri()).thenReturn(uri);
    when(uriInfo.getQueryParameters()).thenReturn(new MultivaluedHashMap<>());
    when(uriInfo.getPathParameters()).thenReturn(new MultivaluedHashMap<>());
    when(uriInfo.getPath()).thenReturn("bucket/key");
    ContainerRequestContext context = mock(ContainerRequestContext.class);
    when(context.getUriInfo()).thenReturn(uriInfo);
    when(context.getHeaders()).thenReturn(new MultivaluedHashMap<>());
    when(context.getMethod()).thenReturn("GET");

    AWSSignatureProcessor processor = new AWSSignatureProcessor();
    processor.setContext(context);
    processor.setClock(Clock.fixed(Instant.parse("2026-12-30T00:01:00Z"), ZoneOffset.UTC));

    assertErrorResponse(S3ErrorTable.AUTHORIZATION_QUERY_PARAMETERS_ERROR, processor::parseSignature);
  }

  @Test
  public void testUnauthenticatedRequestReturnsVersionNoneWithoutPayloadHashError() throws Exception {
    UriInfo uriInfo = mock(UriInfo.class);
    when(uriInfo.getRequestUri()).thenReturn(new URI("http://localhost:9878/"));
    when(uriInfo.getQueryParameters()).thenReturn(new MultivaluedHashMap<>());
    ContainerRequestContext context = mock(ContainerRequestContext.class);
    when(context.getUriInfo()).thenReturn(uriInfo);
    when(context.getHeaders()).thenReturn(new MultivaluedHashMap<>());
    when(context.getMethod()).thenReturn("GET");

    AWSSignatureProcessor processor = new AWSSignatureProcessor();
    processor.setContext(context);

    SignatureInfo info = processor.parseSignature();
    assertEquals(Version.NONE, info.getVersion());
    assertNull(info.getPayloadHash());
  }
}
