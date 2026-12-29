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

import org.apache.hadoop.ozone.s3.endpoint.BucketEndpoint;
import org.apache.hadoop.ozone.s3.endpoint.CompleteMultipartUploadRequestUnmarshaller;
import org.apache.hadoop.ozone.s3.endpoint.MultiDeleteRequestUnmarshaller;
import org.apache.hadoop.ozone.s3.endpoint.ObjectEndpoint;
import org.apache.hadoop.ozone.s3.endpoint.PlainTextMultipartUploadReader;
import org.apache.hadoop.ozone.s3.endpoint.RootEndpoint;
import org.apache.hadoop.ozone.s3.exception.BadRequestExceptionMapper;
import org.apache.hadoop.ozone.s3.exception.OS3ExceptionMapper;
import org.apache.hadoop.ozone.s3.exception.OSTSExceptionMapper;
import org.apache.hadoop.ozone.s3.exception.OSTSNotFoundExceptionMapper;
import org.glassfish.jersey.server.ResourceConfig;

/**
 * JaxRS resource definition.
 */
public class GatewayApplication extends ResourceConfig {
  public GatewayApplication() {
    registerClasses(
        RootEndpoint.class,
        BucketEndpoint.class,
        ObjectEndpoint.class,
        AuthorizationFilter.class,
        ClientIpFilter.class,
        HeaderPreprocessor.class,
        ReadConsistencyFilter.class,
        VirtualHostStyleFilter.class,
        CommonHeadersContainerResponseFilter.class,
        TracingFilter.class,
        PendingOperationsListener.class,
        S3STSHeadersResponseFilter.class,
        BadRequestExceptionMapper.class,
        OS3ExceptionMapper.class,
        OSTSExceptionMapper.class,
        OSTSNotFoundExceptionMapper.class,
        CompleteMultipartUploadRequestUnmarshaller.class,
        MultiDeleteRequestUnmarshaller.class,
        PlainTextMultipartUploadReader.class);
  }
}
