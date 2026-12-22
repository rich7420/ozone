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

import java.util.Base64;
import javax.ws.rs.core.Response.ResponseBuilder;
import javax.xml.bind.annotation.XmlAccessType;
import javax.xml.bind.annotation.XmlAccessorType;
import javax.xml.bind.annotation.XmlElement;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.S3ObjectChecksum;
import org.apache.hadoop.ozone.s3.TrailerHeader;
import org.apache.hadoop.ozone.s3.util.S3Consts;

/** S3 representation of a stored full-object checksum. */
@XmlAccessorType(XmlAccessType.NONE)
public final class ObjectChecksum {
  private static final String FULL_OBJECT = "FULL_OBJECT";
  private TrailerHeader trailer;
  private String value;

  private ObjectChecksum() {
    // JAXB
  }

  static ObjectChecksum from(S3ObjectChecksum checksum) {
    if (checksum == null || !checksum.hasAlgorithm() || !checksum.hasValue()) {
      return null;
    }
    TrailerHeader trailer = TrailerHeader.forAlgorithm(checksum.getAlgorithm());
    if (trailer == TrailerHeader.NONE) {
      return null;
    }
    ObjectChecksum result = new ObjectChecksum();
    result.trailer = trailer;
    result.value = Base64.getEncoder().encodeToString(checksum.getValue().toByteArray());
    return result;
  }

  static void addHeaders(ResponseBuilder response, S3ObjectChecksum checksum) {
    ObjectChecksum result = from(checksum);
    if (result != null) {
      response.header(result.trailer.getHeaderName(), result.value);
      response.header(S3Consts.X_AMZ_CHECKSUM_TYPE, FULL_OBJECT);
    }
  }

  @XmlElement(name = "ChecksumCRC32")
  public String getChecksumCRC32() {
    return trailer == TrailerHeader.CRC32 ? value : null;
  }

  @XmlElement(name = "ChecksumCRC32C")
  public String getChecksumCRC32C() {
    return trailer == TrailerHeader.CRC32C ? value : null;
  }

  @XmlElement(name = "ChecksumCRC64NVME")
  public String getChecksumCRC64NVME() {
    return trailer == TrailerHeader.CRC64NVME ? value : null;
  }

  @XmlElement(name = "ChecksumSHA1")
  public String getChecksumSHA1() {
    return trailer == TrailerHeader.SHA1 ? value : null;
  }

  @XmlElement(name = "ChecksumSHA256")
  public String getChecksumSHA256() {
    return trailer == TrailerHeader.SHA256 ? value : null;
  }

  @XmlElement(name = "ChecksumType")
  public String getChecksumType() {
    return FULL_OBJECT;
  }
}
