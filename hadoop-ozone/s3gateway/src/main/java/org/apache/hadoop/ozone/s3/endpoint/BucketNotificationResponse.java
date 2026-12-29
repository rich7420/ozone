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

import javax.xml.bind.annotation.XmlAccessType;
import javax.xml.bind.annotation.XmlAccessorType;
import javax.xml.bind.annotation.XmlRootElement;
import org.apache.hadoop.ozone.s3.util.S3Consts;

/**
 * Response body for S3 {@code GetBucketNotificationConfiguration} ({@code GET /{bucket}?notification})
 * when no bucket notification configuration is set. Per AWS S3, unconfigured buckets return an empty
 * {@code <NotificationConfiguration/>} element.
 */
@XmlAccessorType(XmlAccessType.FIELD)
@XmlRootElement(name = "NotificationConfiguration", namespace = S3Consts.S3_XML_NAMESPACE)
public class BucketNotificationResponse {
}
