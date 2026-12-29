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

import java.io.IOException;
import java.util.Set;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import org.apache.hadoop.ozone.audit.S3GAction;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.s3.exception.OS3Exception;
import org.apache.hadoop.ozone.s3.exception.S3ErrorTable;
import org.apache.hadoop.ozone.s3.util.S3Consts.QueryParams;

/**
 * Handles read-only S3 bucket configuration discovery for subresources that Ozone does not
 * store ({@code ?cors}, {@code ?policy}, {@code ?ownershipControls}, {@code ?publicAccessBlock},
 * and {@code ?notification}).
 *
 * <p>Because Ozone has no stored configuration for these subresources, AWS-compatible clients
 * (such as Terraform, rclone, and AWS SDKs) expect standard S3 absent-state responses after
 * bucket existence, authorization, and expected-bucket-owner verification:
 * {@code 404} with the AWS-defined subresource error code for CORS/policy/ownership/PAB, and
 * {@code 200 <NotificationConfiguration/>} for notification. Mutating {@code PUT}/{@code DELETE}
 * requests continue to return {@code 501 NotImplemented}.
 */
class BucketAbsentConfigDiscoveryHandler extends BucketOperationHandler {

  static final Set<String> DISCOVERY_SUBRESOURCES = Set.of(
      QueryParams.CORS,
      QueryParams.POLICY,
      QueryParams.OWNERSHIP_CONTROLS,
      QueryParams.PUBLIC_ACCESS_BLOCK,
      QueryParams.NOTIFICATION);

  @Override
  Response handleGetRequest(S3RequestContext context, String bucketName)
      throws IOException, OS3Exception {
    if (queryParams().get(QueryParams.CORS) != null) {
      verifyBucketAccess(context, S3GAction.GET_BUCKET_CORS, bucketName);
      throw S3ErrorTable.newError(S3ErrorTable.NO_SUCH_CORS_CONFIGURATION, bucketName);
    }
    if (queryParams().get(QueryParams.POLICY) != null) {
      verifyBucketAccess(context, S3GAction.GET_BUCKET_POLICY, bucketName);
      throw S3ErrorTable.newError(S3ErrorTable.NO_SUCH_BUCKET_POLICY, bucketName);
    }
    if (queryParams().get(QueryParams.OWNERSHIP_CONTROLS) != null) {
      verifyBucketAccess(context, S3GAction.GET_BUCKET_OWNERSHIP_CONTROLS, bucketName);
      throw S3ErrorTable.newError(S3ErrorTable.OWNERSHIP_CONTROLS_NOT_FOUND, bucketName);
    }
    if (queryParams().get(QueryParams.PUBLIC_ACCESS_BLOCK) != null) {
      verifyBucketAccess(context, S3GAction.GET_BUCKET_PUBLIC_ACCESS_BLOCK, bucketName);
      throw S3ErrorTable.newError(S3ErrorTable.NO_SUCH_PUBLIC_ACCESS_BLOCK_CONFIGURATION, bucketName);
    }
    if (queryParams().get(QueryParams.NOTIFICATION) != null) {
      verifyBucketAccess(context, S3GAction.GET_BUCKET_NOTIFICATION, bucketName);
      return Response.ok(new BucketNotificationResponse(), MediaType.APPLICATION_XML_TYPE).build();
    }
    return null;
  }

  private void verifyBucketAccess(S3RequestContext context, S3GAction action, String bucketName)
      throws IOException, OS3Exception {
    context.setAction(action);
    OzoneBucket bucket = context.getBucket(bucketName);
    S3Owner.verifyBucketOwnerCondition(getHeaders(), bucketName, bucket.getOwner());
  }

  @Override
  S3GAction getAction() {
    for (String subresource : DISCOVERY_SUBRESOURCES) {
      if (queryParams().get(subresource) != null) {
        return S3GAction.NOT_IMPLEMENTED;
      }
    }
    return null;
  }
}
