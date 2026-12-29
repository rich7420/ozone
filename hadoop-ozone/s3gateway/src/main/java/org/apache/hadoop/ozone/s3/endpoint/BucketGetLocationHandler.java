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
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import org.apache.hadoop.ozone.audit.S3GAction;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.s3.exception.OS3Exception;
import org.apache.hadoop.ozone.s3.util.S3Consts;
import org.apache.hadoop.ozone.s3.util.S3Consts.QueryParams;

/**
 * Handles GET bucket {@code ?location} ({@code GetBucketLocation}).
 */
class BucketGetLocationHandler extends BucketOperationHandler {

  @Override
  Response handleGetRequest(S3RequestContext context, String bucketName)
      throws IOException, OS3Exception {
    if (queryParams().get(QueryParams.LOCATION) == null) {
      return null;
    }

    context.setAction(S3GAction.GET_BUCKET_LOCATION);
    OzoneBucket bucket = context.getBucket(bucketName);
    S3Owner.verifyBucketOwnerCondition(getHeaders(), bucketName, bucket.getOwner());
    String region = resolveBucketRegion();
    // Per AWS S3 GetBucketLocation, us-east-1 returns an empty LocationConstraint element.
    String locationConstraint = S3Consts.DEFAULT_S3_REGION.equals(region) ? null : region;
    return Response.ok(new BucketLocationResponse(locationConstraint), MediaType.APPLICATION_XML_TYPE).build();
  }

  @Override
  S3GAction getAction() {
    return queryParams().get(QueryParams.LOCATION) == null ? null : S3GAction.NOT_IMPLEMENTED;
  }
}
