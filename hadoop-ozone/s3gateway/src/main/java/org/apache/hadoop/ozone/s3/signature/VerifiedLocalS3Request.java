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

package org.apache.hadoop.ozone.s3.signature;

import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.INTERNAL_ERROR;
import static org.apache.hadoop.ozone.s3.exception.S3ErrorTable.newError;

import jakarta.annotation.Nullable;
import java.util.Objects;
import org.apache.hadoop.ozone.s3.exception.OS3Exception;

/**
 * Request-scoped proof produced by {@link LocalS3AuthVerifier} after verifying a local SigV4 request.
 *
 * <p>Retains the derived signing key only for HMAC-signed streaming uploads so chunk and trailer
 * signatures can be verified without exposing the static secret key to endpoints.
 */
public final class VerifiedLocalS3Request {

  public static final String REQUEST_PROPERTY =
      "org.apache.hadoop.ozone.s3.local.verifiedRequest";

  private final String dateTime;
  private final String credentialScope;
  private final String seedSignature;
  private final byte[] signingKey;

  VerifiedLocalS3Request(String dateTime, String credentialScope, String seedSignature,
      @Nullable byte[] signingKey) {
    this.dateTime = Objects.requireNonNull(dateTime, "dateTime");
    this.credentialScope = Objects.requireNonNull(credentialScope, "credentialScope");
    this.seedSignature = Objects.requireNonNull(seedSignature, "seedSignature");
    this.signingKey = signingKey == null ? null : signingKey.clone();
  }

  public ChunksValidator createChunkValidator(String resource) throws OS3Exception {
    if (signingKey == null) {
      throw newError(INTERNAL_ERROR, resource)
          .withMessage("Local chunk-signature verification requested without a derived signing key.");
    }
    return new ChunksValidator(signingKey.clone(), dateTime, credentialScope, seedSignature, resource);
  }

  @Override
  public String toString() {
    return "VerifiedLocalS3Request{credentialScope='" + credentialScope + "'}";
  }
}
