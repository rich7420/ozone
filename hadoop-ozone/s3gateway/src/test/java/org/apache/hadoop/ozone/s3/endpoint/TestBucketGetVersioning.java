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
import static org.apache.hadoop.ozone.s3.util.S3Consts.EXPECTED_BUCKET_OWNER_HEADER;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.io.StringWriter;
import javax.ws.rs.core.HttpHeaders;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import javax.xml.bind.JAXBContext;
import javax.xml.bind.Marshaller;
import org.apache.hadoop.ozone.client.BucketArgs;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneClientStub;
import org.apache.hadoop.ozone.s3.exception.S3ErrorTable;
import org.apache.hadoop.ozone.s3.util.S3Consts;
import org.apache.hadoop.ozone.s3.util.S3Consts.QueryParams;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Tests for {@code GET /{bucket}?versioning} ({@code GetBucketVersioning}). */
public class TestBucketGetVersioning {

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
  public void getBucketVersioningReturnsEmptyConfigurationForUnversionedBucket() throws Exception {
    bucketEndpoint.queryParamsForTest().set(QueryParams.VERSIONING, "");

    Response response = bucketEndpoint.get(BUCKET_NAME);

    assertEquals(HTTP_OK, response.getStatus());
    assertEquals(MediaType.APPLICATION_XML_TYPE, response.getMediaType());
    BucketVersioningResponse entity = assertInstanceOf(BucketVersioningResponse.class, response.getEntity());

    String xml = marshal(entity);
    assertEquals("<?xml version=\"1.0\" encoding=\"UTF-8\" standalone=\"yes\"?>"
        + "<VersioningConfiguration xmlns=\"" + S3Consts.S3_XML_NAMESPACE + "\"/>", xml);
    assertFalse(xml.contains("Status"), xml);
    assertFalse(xml.contains("MfaDelete"), xml);
  }

  @Test
  public void getBucketVersioningFailsForMissingBucket() {
    bucketEndpoint.queryParamsForTest().set(QueryParams.VERSIONING, "");

    assertErrorResponse(S3ErrorTable.NO_SUCH_BUCKET, () -> bucketEndpoint.get("no-such-bucket"));
  }

  @Test
  public void getBucketVersioningRejectsMismatchedExpectedOwner() throws Exception {
    String ownedBucket = "owned-bucket";
    clientStub.getObjectStore().getS3Volume().createBucket(
        ownedBucket, BucketArgs.newBuilder().setOwner("bucket-owner").build());
    HttpHeaders headers = mock(HttpHeaders.class);
    when(headers.getHeaderString(EXPECTED_BUCKET_OWNER_HEADER)).thenReturn("wrong-owner");
    BucketEndpoint ownerCheckedEndpoint = EndpointBuilder.newBucketEndpointBuilder()
        .setClient(clientStub)
        .setHeaders(headers)
        .build();
    ownerCheckedEndpoint.queryParamsForTest().set(QueryParams.VERSIONING, "");

    assertErrorResponse(S3ErrorTable.BUCKET_OWNER_MISMATCH, () -> ownerCheckedEndpoint.get(ownedBucket));
  }

  @Test
  public void getBucketVersioningRejectsNativeOzoneVersionedBucket() throws Exception {
    String versionedBucket = "native-versioned";
    clientStub.getObjectStore().getS3Volume().createBucket(
        versionedBucket, BucketArgs.newBuilder().setVersioning(true).build());
    bucketEndpoint.queryParamsForTest().set(QueryParams.VERSIONING, "");

    assertErrorResponse(S3ErrorTable.NOT_IMPLEMENTED, () -> bucketEndpoint.get(versionedBucket));
  }

  @Test
  public void putAndDeleteBucketVersioningRemainNotImplemented() throws Exception {
    bucketEndpoint.queryParamsForTest().set(QueryParams.VERSIONING, "");

    assertErrorResponse(S3ErrorTable.NOT_IMPLEMENTED, () -> bucketEndpoint.put(BUCKET_NAME, null));
    assertErrorResponse(S3ErrorTable.NOT_IMPLEMENTED, () -> bucketEndpoint.delete(BUCKET_NAME));
    assertNotNull(clientStub.getObjectStore().getS3Bucket(BUCKET_NAME));
  }

  private static String marshal(BucketVersioningResponse entity) throws Exception {
    JAXBContext context = JAXBContext.newInstance(BucketVersioningResponse.class);
    Marshaller marshaller = context.createMarshaller();
    StringWriter writer = new StringWriter();
    marshaller.marshal(entity, writer);
    return writer.toString();
  }
}
