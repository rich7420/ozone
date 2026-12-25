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

package org.apache.hadoop.ozone.om.helpers;

import com.google.protobuf.ByteString;
import java.util.Arrays;
import java.util.Objects;
import net.jcip.annotations.Immutable;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos;
import org.apache.hadoop.ozone.protocol.proto.OzoneManagerProtocolProtos.S3ObjectChecksum.Algorithm;

/**
 * Digest of the decoded contents of a single S3 PutObject.
 */
@Immutable
public final class S3ObjectChecksum {
  private final Algorithm algorithm;
  private final byte[] value;

  public S3ObjectChecksum(Algorithm algorithm, byte[] value) {
    this.algorithm = Objects.requireNonNull(algorithm, "algorithm == null");
    this.value = value.clone();
  }

  public Algorithm getAlgorithm() {
    return algorithm;
  }

  public byte[] getValue() {
    return value.clone();
  }

  public OzoneManagerProtocolProtos.S3ObjectChecksum getProtobuf() {
    return OzoneManagerProtocolProtos.S3ObjectChecksum.newBuilder()
        .setAlgorithm(algorithm)
        .setValue(ByteString.copyFrom(value))
        .build();
  }

  /** @return the checksum, or null if its algorithm is not known to this version. */
  public static S3ObjectChecksum getFromProtobuf(OzoneManagerProtocolProtos.S3ObjectChecksum checksum) {
    return checksum.hasAlgorithm()
        ? new S3ObjectChecksum(checksum.getAlgorithm(), checksum.getValue().toByteArray()) : null;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof S3ObjectChecksum)) {
      return false;
    }
    S3ObjectChecksum that = (S3ObjectChecksum) o;
    return algorithm == that.algorithm && Arrays.equals(value, that.value);
  }

  @Override
  public int hashCode() {
    return Objects.hash(algorithm, Arrays.hashCode(value));
  }
}
