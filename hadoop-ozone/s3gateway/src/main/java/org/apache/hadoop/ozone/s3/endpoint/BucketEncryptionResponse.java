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
import javax.xml.bind.annotation.XmlElement;
import javax.xml.bind.annotation.XmlRootElement;
import org.apache.hadoop.ozone.s3.util.S3Consts;

/**
 * Response body for S3 {@code GetBucketEncryption} ({@code GET /{bucket}?encryption}) when a
 * bucket has an Ozone KMS encryption key configured.
 */
@XmlAccessorType(XmlAccessType.FIELD)
@XmlRootElement(name = "ServerSideEncryptionConfiguration", namespace = S3Consts.S3_XML_NAMESPACE)
public class BucketEncryptionResponse {

  @XmlElement(name = "Rule", namespace = S3Consts.S3_XML_NAMESPACE)
  private Rule rule;

  public BucketEncryptionResponse() {
  }

  public BucketEncryptionResponse(String sseAlgorithm, String kmsMasterKeyId) {
    this.rule = new Rule(new ApplyServerSideEncryptionByDefault(sseAlgorithm, kmsMasterKeyId));
  }

  public Rule getRule() {
    return rule;
  }

  /**
   * XML element {@code <Rule>} inside {@code <ServerSideEncryptionConfiguration>}.
   */
  @XmlAccessorType(XmlAccessType.FIELD)
  public static class Rule {

    @XmlElement(name = "ApplyServerSideEncryptionByDefault", namespace = S3Consts.S3_XML_NAMESPACE)
    private ApplyServerSideEncryptionByDefault applyByDefault;

    public Rule() {
    }

    public Rule(ApplyServerSideEncryptionByDefault applyByDefault) {
      this.applyByDefault = applyByDefault;
    }

    public ApplyServerSideEncryptionByDefault getApplyByDefault() {
      return applyByDefault;
    }
  }

  /**
   * XML element {@code <ApplyServerSideEncryptionByDefault>}.
   */
  @XmlAccessorType(XmlAccessType.FIELD)
  public static class ApplyServerSideEncryptionByDefault {

    @XmlElement(name = "SSEAlgorithm", namespace = S3Consts.S3_XML_NAMESPACE)
    private String sseAlgorithm;

    @XmlElement(name = "KMSMasterKeyID", namespace = S3Consts.S3_XML_NAMESPACE)
    private String kmsMasterKeyId;

    public ApplyServerSideEncryptionByDefault() {
    }

    public ApplyServerSideEncryptionByDefault(String sseAlgorithm, String kmsMasterKeyId) {
      this.sseAlgorithm = sseAlgorithm;
      this.kmsMasterKeyId = kmsMasterKeyId;
    }

    public String getSseAlgorithm() {
      return sseAlgorithm;
    }

    public String getKmsMasterKeyId() {
      return kmsMasterKeyId;
    }
  }
}
