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
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.io.StringWriter;
import java.util.Locale;
import java.util.stream.Stream;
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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/** Tests for truthful absent-state S3 bucket configuration discovery endpoints. */
public class TestBucketAbsentConfigDiscovery {

  private static final String BUCKET_NAME = "discovery-bucket";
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

  private static Stream<Arguments> absentNotFoundSubresources() {
    return Stream.of(
        Arguments.of(QueryParams.CORS, S3ErrorTable.NO_SUCH_CORS_CONFIGURATION),
        Arguments.of(QueryParams.POLICY, S3ErrorTable.NO_SUCH_BUCKET_POLICY),
        Arguments.of(QueryParams.OWNERSHIP_CONTROLS, S3ErrorTable.OWNERSHIP_CONTROLS_NOT_FOUND),
        Arguments.of(QueryParams.PUBLIC_ACCESS_BLOCK, S3ErrorTable.NO_SUCH_PUBLIC_ACCESS_BLOCK_CONFIGURATION),
        Arguments.of(QueryParams.ENCRYPTION, S3ErrorTable.SERVER_SIDE_ENCRYPTION_CONFIGURATION_NOT_FOUND),
        Arguments.of(QueryParams.OBJECT_LOCK, S3ErrorTable.OBJECT_LOCK_CONFIGURATION_NOT_FOUND));
  }

  private static Stream<String> allDiscoverySubresources() {
    return Stream.of(
        QueryParams.CORS,
        QueryParams.POLICY,
        QueryParams.OWNERSHIP_CONTROLS,
        QueryParams.PUBLIC_ACCESS_BLOCK,
        QueryParams.NOTIFICATION,
        QueryParams.ENCRYPTION,
        QueryParams.OBJECT_LOCK);
  }

  @ParameterizedTest
  @MethodSource("absentNotFoundSubresources")
  public void getReturnsAwsAbsentNotFoundForExistingBucket(String subresource, S3ErrorTable expectedError) {
    bucketEndpoint.queryParamsForTest().set(subresource, "");

    assertErrorResponse(expectedError, () -> bucketEndpoint.get(BUCKET_NAME));
  }

  @Test
  public void getNotificationReturnsEmptyNotificationConfiguration() throws Exception {
    bucketEndpoint.queryParamsForTest().set(QueryParams.NOTIFICATION, "");

    Response response = bucketEndpoint.get(BUCKET_NAME);

    assertEquals(HTTP_OK, response.getStatus());
    assertEquals(MediaType.APPLICATION_XML_TYPE, response.getMediaType());
    BucketNotificationResponse entity = assertInstanceOf(BucketNotificationResponse.class, response.getEntity());
    assertEquals("<?xml version=\"1.0\" encoding=\"UTF-8\" standalone=\"yes\"?>"
        + "<NotificationConfiguration xmlns=\"" + S3Consts.S3_XML_NAMESPACE + "\"/>", marshal(entity));
  }

  @Test
  public void getEncryptionReturnsKmsConfigurationForEncryptedBucket() throws Exception {
    String encryptedBucket = "encrypted-discovery-bucket";
    clientStub.getObjectStore().getS3Volume().createBucket(
        encryptedBucket, BucketArgs.newBuilder().setBucketEncryptionKey("local-kms-key").build());
    bucketEndpoint.queryParamsForTest().set(QueryParams.ENCRYPTION, "");

    Response response = bucketEndpoint.get(encryptedBucket);

    assertEquals(HTTP_OK, response.getStatus());
    assertEquals(MediaType.APPLICATION_XML_TYPE, response.getMediaType());
    BucketEncryptionResponse entity = assertInstanceOf(BucketEncryptionResponse.class, response.getEntity());
    assertEquals(ServerSideEncryption.AWS_KMS, entity.getRule().getApplyByDefault().getSseAlgorithm());
    assertEquals("local-kms-key", entity.getRule().getApplyByDefault().getKmsMasterKeyId());
    assertEquals("<?xml version=\"1.0\" encoding=\"UTF-8\" standalone=\"yes\"?>"
        + "<ServerSideEncryptionConfiguration xmlns=\"" + S3Consts.S3_XML_NAMESPACE + "\">"
        + "<Rule><ApplyServerSideEncryptionByDefault>"
        + "<SSEAlgorithm>aws:kms</SSEAlgorithm>"
        + "<KMSMasterKeyID>local-kms-key</KMSMasterKeyID>"
        + "</ApplyServerSideEncryptionByDefault></Rule>"
        + "</ServerSideEncryptionConfiguration>", marshal(entity));
  }

  @ParameterizedTest
  @MethodSource("allDiscoverySubresources")
  public void getReturnsNoSuchBucketWhenBucketMissing(String subresource) {
    bucketEndpoint.queryParamsForTest().set(subresource, "");

    assertErrorResponse(S3ErrorTable.NO_SUCH_BUCKET, () -> bucketEndpoint.get("missing-bucket"));
  }

  @ParameterizedTest
  @MethodSource("allDiscoverySubresources")
  public void getRejectsMismatchedExpectedBucketOwner(String subresource) throws Exception {
    String ownedBucket = "owned-" + subresource.toLowerCase(Locale.ROOT);
    clientStub.getObjectStore().getS3Volume().createBucket(
        ownedBucket, BucketArgs.newBuilder().setOwner("bucket-owner").build());
    HttpHeaders headers = mock(HttpHeaders.class);
    when(headers.getHeaderString(EXPECTED_BUCKET_OWNER_HEADER)).thenReturn("wrong-owner");
    BucketEndpoint ownerCheckedEndpoint = EndpointBuilder.newBucketEndpointBuilder()
        .setClient(clientStub)
        .setHeaders(headers)
        .build();
    ownerCheckedEndpoint.queryParamsForTest().set(subresource, "");

    assertErrorResponse(S3ErrorTable.BUCKET_OWNER_MISMATCH, () -> ownerCheckedEndpoint.get(ownedBucket));
  }

  @ParameterizedTest
  @MethodSource("allDiscoverySubresources")
  public void putAndDeleteRemainNotImplemented(String subresource) throws Exception {
    bucketEndpoint.queryParamsForTest().set(subresource, "");

    assertErrorResponse(S3ErrorTable.NOT_IMPLEMENTED, () -> bucketEndpoint.put(BUCKET_NAME, null));
    assertErrorResponse(S3ErrorTable.NOT_IMPLEMENTED, () -> bucketEndpoint.delete(BUCKET_NAME));
    assertNotNull(clientStub.getObjectStore().getS3Bucket(BUCKET_NAME));
  }

  private static String marshal(Object response) throws Exception {
    JAXBContext context = JAXBContext.newInstance(response.getClass());
    Marshaller marshaller = context.createMarshaller();
    StringWriter writer = new StringWriter();
    marshaller.marshal(response, writer);
    return writer.toString();
  }
}
