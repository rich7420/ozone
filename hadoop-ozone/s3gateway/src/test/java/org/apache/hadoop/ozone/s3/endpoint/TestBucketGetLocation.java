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

package org.apache.hadoop.ozone.s3.endpoint;

import static java.net.HttpURLConnection.HTTP_OK;
import static org.apache.hadoop.ozone.s3.endpoint.EndpointTestUtils.assertErrorResponse;
import static org.apache.hadoop.ozone.s3.util.S3Consts.BUCKET_REGION_HEADER;
import static org.apache.hadoop.ozone.s3.util.S3Consts.DEFAULT_S3_REGION;
import static org.apache.hadoop.ozone.s3.util.S3Consts.EXPECTED_BUCKET_OWNER_HEADER;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.io.StringWriter;
import java.util.SplittableRandom;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.Response;
import javax.xml.bind.JAXBContext;
import javax.xml.bind.Marshaller;
import org.apache.hadoop.ozone.client.BucketArgs;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneClientStub;
import org.apache.hadoop.ozone.s3.exception.S3ErrorTable;
import org.apache.hadoop.ozone.s3.signature.SignatureInfo;
import org.apache.hadoop.ozone.s3.util.S3Consts;
import org.apache.hadoop.ozone.s3.util.S3Consts.QueryParams;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Tests for {@code GET /{bucket}?location} ({@code GetBucketLocation}). */
public class TestBucketGetLocation {

  private static final String BUCKET_NAME = "my-bucket";
  private OzoneClient clientStub;
  private BucketEndpoint bucketEndpoint;

  @BeforeEach
  public void setup() throws IOException {
    clientStub = new OzoneClientStub();
    clientStub.getObjectStore().createS3Bucket(BUCKET_NAME);

    bucketEndpoint = EndpointBuilder.newBucketEndpointBuilder()
        .setClient(clientStub)
        .build();
  }

  @Test
  public void getBucketLocationReturnsEmptyConstraintForDefaultRegion() throws Exception {
    bucketEndpoint.queryParamsForTest().set(QueryParams.LOCATION, "");

    Response response = bucketEndpoint.get(BUCKET_NAME);

    assertEquals(HTTP_OK, response.getStatus());
    BucketLocationResponse entity = assertInstanceOf(BucketLocationResponse.class, response.getEntity());
    assertNull(entity.getLocationConstraint());

    String xml = marshal(entity);
    assertEquals("<?xml version=\"1.0\" encoding=\"UTF-8\" standalone=\"yes\"?>"
        + "<LocationConstraint xmlns=\"" + S3Consts.S3_XML_NAMESPACE + "\"/>", xml);
  }

  @Test
  public void getBucketLocationReturnsSignedRegionForNonDefaultRegion() throws Exception {
    BucketEndpoint euEndpoint = EndpointBuilder.newBucketEndpointBuilder()
        .setClient(clientStub)
        .setSignatureInfo(new SignatureInfo.Builder(SignatureInfo.Version.V4)
            .setCredentialScope("20261229/eu-west-1/s3/aws4_request")
            .build())
        .build();
    euEndpoint.queryParamsForTest().set(QueryParams.LOCATION, "");

    Response response = euEndpoint.get(BUCKET_NAME);

    assertEquals(HTTP_OK, response.getStatus());
    BucketLocationResponse entity = assertInstanceOf(BucketLocationResponse.class, response.getEntity());
    assertEquals("eu-west-1", entity.getLocationConstraint());
  }

  @Test
  public void getBucketLocationFailsForMissingBucket() {
    bucketEndpoint.queryParamsForTest().set(QueryParams.LOCATION, "");

    assertErrorResponse(S3ErrorTable.NO_SUCH_BUCKET, () -> bucketEndpoint.get("no-such-bucket"));
  }

  @Test
  public void getBucketLocationRejectsMismatchedExpectedOwner() throws Exception {
    String ownedBucket = "owned-bucket";
    clientStub.getObjectStore().getS3Volume().createBucket(
        ownedBucket, BucketArgs.newBuilder().setOwner("bucket-owner").build());
    HttpHeaders headers = mock(HttpHeaders.class);
    when(headers.getHeaderString(EXPECTED_BUCKET_OWNER_HEADER)).thenReturn("wrong-owner");
    BucketEndpoint ownerCheckedEndpoint = EndpointBuilder.newBucketEndpointBuilder()
        .setClient(clientStub)
        .setHeaders(headers)
        .build();
    ownerCheckedEndpoint.queryParamsForTest().set(QueryParams.LOCATION, "");

    assertErrorResponse(S3ErrorTable.BUCKET_OWNER_MISMATCH, () -> ownerCheckedEndpoint.get(ownedBucket));
  }

  @Test
  public void putAndDeleteBucketLocationRemainNotImplemented() {
    bucketEndpoint.queryParamsForTest().set(QueryParams.LOCATION, "");

    assertErrorResponse(S3ErrorTable.NOT_IMPLEMENTED, () -> bucketEndpoint.put(BUCKET_NAME, null));
    assertErrorResponse(S3ErrorTable.NOT_IMPLEMENTED, () -> bucketEndpoint.delete(BUCKET_NAME));
  }

  @ParameterizedTest
  @ValueSource(longs = {13L, 14L, 15L})
  public void regionDiscoveryPropertyFuzzKeepsHeadAndLocationConsistent(long seed) throws Exception {
    SplittableRandom rng = new SplittableRandom(seed);
    String[][] scopeAndExpectedRegion = {
        {null, DEFAULT_S3_REGION},
        {"", DEFAULT_S3_REGION},
        {"malformed", DEFAULT_S3_REGION},
        {"20261229//s3/aws4_request", DEFAULT_S3_REGION},
        {"20261229/   /s3/aws4_request", DEFAULT_S3_REGION},
        {"20261229/us-east-1/s3/aws4_request", DEFAULT_S3_REGION},
        {"20261229/eu-west-1/s3/aws4_request", "eu-west-1"},
        {"20261229/ap-northeast-1/s3/aws4_request", "ap-northeast-1"},
        {"20261229/eu<tag>&1/s3/aws4_request", "eu<tag>&1"}
    };
    for (int i = 0; i < 60; i++) {
      String[] pair = scopeAndExpectedRegion[rng.nextInt(scopeAndExpectedRegion.length)];
      String scope = pair[0];
      String expectedRegion = pair[1];
      SignatureInfo sig = scope == null
          ? new SignatureInfo.Builder(SignatureInfo.Version.NONE).build()
          : new SignatureInfo.Builder(SignatureInfo.Version.V4).setCredentialScope(scope).build();
      BucketEndpoint ep = EndpointBuilder.newBucketEndpointBuilder()
          .setClient(clientStub)
          .setSignatureInfo(sig)
          .build();

      Response headResp = ep.head(BUCKET_NAME);
      assertEquals(HTTP_OK, headResp.getStatus(), "seed=" + seed + " i=" + i);
      assertEquals(expectedRegion, headResp.getHeaderString(BUCKET_REGION_HEADER),
          "seed=" + seed + " i=" + i + " scope=" + scope);

      ep.queryParamsForTest().set(QueryParams.LOCATION, "");
      Response locResp = ep.get(BUCKET_NAME);
      assertEquals(HTTP_OK, locResp.getStatus(), "seed=" + seed + " i=" + i);
      BucketLocationResponse entity = assertInstanceOf(BucketLocationResponse.class, locResp.getEntity());
      String expectedConstraint = DEFAULT_S3_REGION.equals(expectedRegion) ? null : expectedRegion;
      assertEquals(expectedConstraint, entity.getLocationConstraint(),
          "seed=" + seed + " i=" + i + " scope=" + scope);

      String xml = marshal(entity);
      assertFalse(xml.contains("<tag>"), "XML must escape special characters: " + xml);
    }
  }

  private static String marshal(BucketLocationResponse entity) throws Exception {
    JAXBContext context = JAXBContext.newInstance(BucketLocationResponse.class);
    Marshaller marshaller = context.createMarshaller();
    StringWriter writer = new StringWriter();
    marshaller.marshal(entity, writer);
    return writer.toString();
  }
}
