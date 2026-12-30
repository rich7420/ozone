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

package org.apache.hadoop.ozone.local;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.Proxy;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.SplittableRandom;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.conf.StorageUnit;
import org.apache.hadoop.ozone.ClientConfigForTesting;
import org.apache.hadoop.ozone.OzoneConfigKeys;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.s3.S3GatewayConfigKeys;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.core.interceptor.Context;
import software.amazon.awssdk.core.interceptor.ExecutionAttributes;
import software.amazon.awssdk.core.interceptor.ExecutionInterceptor;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.ListBucketsResponse;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.StorageClass;

/**
 * Integration tests for the S3 Gateway of the {@code ozone local} runtime.
 */
class TestLocalOzoneS3 {

  private static final DateTimeFormatter AMZ_DATE_FORMAT =
      DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC);
  private static final DateTimeFormatter DATE_STAMP_FORMAT =
      DateTimeFormatter.ofPattern("yyyyMMdd").withZone(ZoneOffset.UTC);
  private static final String EMPTY_SHA256 =
      "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

  @TempDir
  private Path tempDir;

  /**
   * Local S3 SigV4 authentication is enforced by default: matching credentials (including streaming
   * signed chunk uploads and explicit STANDARD storage class) succeed, bad credentials/regions/
   * unsigned requests/tampered chunks/tampered XML bodies are rejected with AWS-compatible S3 errors,
   * and neither the secret nor its derived signing key is exposed on /conf or /jmx.
   */
  @Test
  void s3GatewayEnforcesLocalSigV4ByDefaultAndProtectsSecretMaterial() throws Exception {
    String accessKey = "local-dev";
    String canarySecret = "canary-secret-w4b-9f3a7c1d";
    String region = "eu-west-1";
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(tempDir.resolve("local-ozone-s3-auth"))
        .setS3AccessKey(accessKey)
        .setS3SecretKey(canarySecret)
        .setS3Region(region)
        .build();
    OzoneConfiguration conf = new OzoneConfiguration();
    ClientConfigForTesting.newBuilder(StorageUnit.MB).applyTo(conf);

    try (LocalOzoneCluster cluster = new LocalOzoneCluster(config, conf)) {
      cluster.start();

      assertTrue(cluster.getS3gPort() > 0);
      assertTrue(cluster.getS3gBoundAddress().getAddress().isLoopbackAddress(),
          () -> cluster.getS3gBoundAddress().toString());

      List<String> observedSha256Headers = new CopyOnWriteArrayList<>();
      try (S3Client s3 = s3Client(cluster.getS3Endpoint(), accessKey, canarySecret, region, observedSha256Headers)) {
        s3.createBucket(request -> request.bucket("auth-smoke"));
        assertTrue(s3.listBuckets().buckets().stream().anyMatch(b -> "auth-smoke".equals(b.name())));
        assertEquals(region, s3.headBucket(b -> b.bucket("auth-smoke")).bucketRegion());
        assertEquals(region, s3.getBucketLocation(b -> b.bucket("auth-smoke")).locationConstraintAsString());
        assertEquals(null, s3.getBucketVersioning(b -> b.bucket("auth-smoke")).status());

        // Truthful absent-state bucket configuration discovery responses (Terraform / rclone / AWS SDKs).
        S3Exception corsEx = assertThrows(S3Exception.class,
            () -> s3.getBucketCors(b -> b.bucket("auth-smoke")));
        assertEquals(404, corsEx.statusCode());
        assertEquals("NoSuchCORSConfiguration", corsEx.awsErrorDetails().errorCode());
        S3Exception policyEx = assertThrows(S3Exception.class,
            () -> s3.getBucketPolicy(b -> b.bucket("auth-smoke")));
        assertEquals(404, policyEx.statusCode());
        assertEquals("NoSuchBucketPolicy", policyEx.awsErrorDetails().errorCode());
        S3Exception ownershipEx = assertThrows(S3Exception.class,
            () -> s3.getBucketOwnershipControls(b -> b.bucket("auth-smoke")));
        assertEquals(404, ownershipEx.statusCode());
        assertEquals("OwnershipControlsNotFoundError", ownershipEx.awsErrorDetails().errorCode());
        S3Exception pabEx = assertThrows(S3Exception.class,
            () -> s3.getPublicAccessBlock(b -> b.bucket("auth-smoke")));
        assertEquals(404, pabEx.statusCode());
        assertEquals("NoSuchPublicAccessBlockConfiguration", pabEx.awsErrorDetails().errorCode());
        var notif = s3.getBucketNotificationConfiguration(b -> b.bucket("auth-smoke"));
        assertTrue(notif.topicConfigurations().isEmpty());
        assertTrue(notif.queueConfigurations().isEmpty());
        assertTrue(notif.lambdaFunctionConfigurations().isEmpty());
        S3Exception encEx = assertThrows(S3Exception.class,
            () -> s3.getBucketEncryption(b -> b.bucket("auth-smoke")));
        assertEquals(404, encEx.statusCode());
        assertEquals("ServerSideEncryptionConfigurationNotFoundError", encEx.awsErrorDetails().errorCode());
        S3Exception lockEx = assertThrows(S3Exception.class,
            () -> s3.getObjectLockConfiguration(b -> b.bucket("auth-smoke")));
        assertEquals(404, lockEx.statusCode());
        assertEquals("ObjectLockConfigurationNotFoundError", lockEx.awsErrorDetails().errorCode());

        // Streamed InputStream triggers AWS SDK v2 signed chunked upload (STREAMING-AWS4-HMAC-SHA256-PAYLOAD*).
        byte[] streamedBytes = "streamed-payload-original".getBytes(UTF_8);
        s3.putObject(request -> request.bucket("auth-smoke").key("object").storageClass(StorageClass.STANDARD),
            RequestBody.fromInputStream(new ByteArrayInputStream(streamedBytes), streamedBytes.length));
        assertTrue(observedSha256Headers.stream().anyMatch(h -> h.startsWith("STREAMING-AWS4-HMAC-SHA256-PAYLOAD")),
            "Expected AWS SDK v2 to exercise signed chunked upload, saw: " + observedSha256Headers);
        assertEquals("streamed-payload-original",
            s3.getObjectAsBytes(request -> request.bucket("auth-smoke").key("object")).asUtf8String());
      }

      // Wrong secret -> 403 SignatureDoesNotMatch
      try (S3Client badSecret = s3Client(cluster.getS3Endpoint(), accessKey, "wrong-secret", region, null)) {
        S3Exception ex = assertThrows(S3Exception.class, badSecret::listBuckets);
        assertEquals(403, ex.statusCode());
        assertEquals("SignatureDoesNotMatch", ex.awsErrorDetails().errorCode());
      }

      // Unknown access key -> 403 InvalidAccessKeyId
      try (S3Client badKey = s3Client(cluster.getS3Endpoint(), "unknown-user", canarySecret, region, null)) {
        S3Exception ex = assertThrows(S3Exception.class, badKey::listBuckets);
        assertEquals(403, ex.statusCode());
        assertEquals("InvalidAccessKeyId", ex.awsErrorDetails().errorCode());
      }

      // Wrong signing region -> 400 AuthorizationHeaderMalformed
      try (S3Client badRegion = s3Client(cluster.getS3Endpoint(), accessKey, canarySecret, "us-east-1", null)) {
        S3Exception ex = assertThrows(S3Exception.class, badRegion::listBuckets);
        assertEquals(400, ex.statusCode());
        assertEquals("AuthorizationHeaderMalformed", ex.awsErrorDetails().errorCode());
      }

      // Unauthenticated HTTP request -> 403 AccessDenied
      HttpResult unauth = sendRawRequest(cluster.getS3Endpoint() + "/auth-smoke", "GET", null, null);
      assertEquals(403, unauth.status);
      assertTrue(unauth.body.contains("<Code>AccessDenied</Code>"), unauth.body);

      // Default embedded local CORS allows loopback preflight without auth and rejects external origins.
      assertDefaultCorsPreflight(cluster.getS3Endpoint() + "/auth-smoke/object");

      // Tampered signed chunk upload -> 403 SignatureDoesNotMatch and original object remains intact.
      HttpResult tamperedChunk = sendTamperedSignedChunkPut(
          cluster.getS3Endpoint(), "auth-smoke", "object", accessKey, canarySecret, region);
      assertEquals(403, tamperedChunk.status, tamperedChunk.body);
      assertTrue(tamperedChunk.body.contains("<Code>SignatureDoesNotMatch</Code>"), tamperedChunk.body);

      // Tampered XML control body on DeleteObjects -> 400 XAmzContentSHA256Mismatch and object stays intact.
      HttpResult tamperedDelete = sendTamperedDeleteObjectsPost(
          cluster.getS3Endpoint(), "auth-smoke", "object", accessKey, canarySecret, region);
      assertEquals(400, tamperedDelete.status, tamperedDelete.body);
      assertTrue(tamperedDelete.body.contains("<Code>XAmzContentSHA256Mismatch</Code>"), tamperedDelete.body);

      try (S3Client s3 = s3Client(cluster.getS3Endpoint(), accessKey, canarySecret, region, null)) {
        assertEquals("streamed-payload-original",
            s3.getObjectAsBytes(request -> request.bucket("auth-smoke").key("object")).asUtf8String());
      }

      // Default local runtime runs headless without s3g-web and exposes single-port readiness/liveness probes.
      assertNull(cluster.getS3WebAdminBoundAddress());
      assertEquals(cluster.getS3Endpoint() + "/-/ready", cluster.getS3HealthEndpoint());
      for (String livePath : new String[]{"/-/live", "/health/live", "/minio/health/live"}) {
        HttpResult live = sendRawRequest(cluster.getS3Endpoint() + livePath, "GET", null, null);
        assertEquals(HttpURLConnection.HTTP_OK, live.status, livePath);
        assertEquals("OK", live.body.trim(), livePath);
      }
      for (String readyPath : new String[]{"/-/ready", "/health/ready", "/minio/health/ready"}) {
        HttpResult ready = sendRawRequest(cluster.getS3Endpoint() + readyPath, "GET", null, null);
        assertEquals(HttpURLConnection.HTTP_OK, ready.status, readyPath);
        assertEquals("READY", ready.body.trim(), readyPath);
      }

      // Signed S3 operations on buckets named 'health' or 'minio' must still succeed without probe collision.
      try (S3Client s3 = s3Client(cluster.getS3Endpoint(), accessKey, canarySecret, region, null)) {
        s3.createBucket(request -> request.bucket("health"));
        s3.putObject(request -> request.bucket("health").key("ready"), RequestBody.fromString("bucket-object"));
        assertEquals("bucket-object",
            s3.getObjectAsBytes(request -> request.bucket("health").key("ready")).asUtf8String());
        s3.createBucket(request -> request.bucket("minio"));
        s3.putObject(request -> request.bucket("minio").key("health/ready"), RequestBody.fromString("minio-object"));
        assertEquals("minio-object",
            s3.getObjectAsBytes(request -> request.bucket("minio").key("health/ready")).asUtf8String());
      }
    }
  }

  /**
   * With --no-s3-auth, the S3 Gateway preserves permissive dev behavior (accepting arbitrary credentials)
   * while still supporting STANDARD storage class on a single datanode.
   */
  @Test
  void s3GatewayAcceptsAnyCredentialsWhenS3AuthDisabled() throws Exception {
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(tempDir.resolve("local-ozone-s3-noauth"))
        .setS3AuthEnabled(false)
        .build();
    OzoneConfiguration conf = new OzoneConfiguration();
    ClientConfigForTesting.newBuilder(StorageUnit.MB).applyTo(conf);

    try (LocalOzoneCluster cluster = new LocalOzoneCluster(config, conf)) {
      cluster.start();

      assertBucketRoundTrip(cluster.getS3Endpoint(), "local-smoke",
          LocalOzoneClusterConfig.LOCAL_S3_ACCESS_KEY, LocalOzoneClusterConfig.LOCAL_S3_SECRET_KEY);
      String unknown = UUID.randomUUID().toString().replace("-", "");
      assertBucketRoundTrip(cluster.getS3Endpoint(), "local-smoke-" + unknown, unknown, unknown);

      try (S3Client s3 = s3Client(cluster.getS3Endpoint(),
          LocalOzoneClusterConfig.LOCAL_S3_ACCESS_KEY, LocalOzoneClusterConfig.LOCAL_S3_SECRET_KEY,
          LocalOzoneClusterConfig.LOCAL_S3_REGION, null)) {
        s3.putObject(request -> request.bucket("local-smoke").key("object").storageClass(StorageClass.STANDARD),
            RequestBody.fromString("payload"));
        assertEquals("payload",
            s3.getObjectAsBytes(request -> request.bucket("local-smoke").key("object")).asUtf8String());
      }
    }
  }

  /** Exercises create, list, put and get with default local SigV4 credentials. */
  @Test
  void awsSdkCanCreateListPutAndGetAgainstLocalRuntime() throws Exception {
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(tempDir.resolve("local-ozone-s3-sdk")).build();

    String bucketName = "local-" + UUID.randomUUID().toString().replace("-", "");
    String keyName = "key-" + UUID.randomUUID().toString().replace("-", "");
    String payload = "local-ozone-s3";
    OzoneConfiguration conf = new OzoneConfiguration();
    ClientConfigForTesting.newBuilder(StorageUnit.MB).applyTo(conf);

    try (LocalOzoneCluster cluster = new LocalOzoneCluster(config, conf)) {
      cluster.start();

      try (S3Client client = s3Client(cluster.getS3Endpoint(),
          LocalOzoneClusterConfig.LOCAL_S3_ACCESS_KEY, LocalOzoneClusterConfig.LOCAL_S3_SECRET_KEY,
          LocalOzoneClusterConfig.LOCAL_S3_REGION, null)) {
        client.createBucket(builder -> builder.bucket(bucketName));

        assertEquals(LocalOzoneClusterConfig.LOCAL_S3_REGION,
            client.headBucket(builder -> builder.bucket(bucketName)).bucketRegion());
        assertEquals("", client.getBucketLocation(builder -> builder.bucket(bucketName))
            .locationConstraintAsString());

        ListBucketsResponse buckets = client.listBuckets();
        assertTrue(buckets.buckets().stream().anyMatch(bucket -> bucketName.equals(bucket.name())));

        client.putObject(builder -> builder.bucket(bucketName).key(keyName), RequestBody.fromString(payload));

        ResponseBytes<GetObjectResponse> response = client.getObjectAsBytes(
            builder -> builder.bucket(bucketName).key(keyName));
        assertEquals(payload, response.asUtf8String());
      }
    }
  }

  /**
   * 3-start persistence, secret rotation, and bucket ownership test:
   * 1) alice/secretA bootstraps buckets and writes an object.
   * 2) alice/secretB warm-restarts: secretA is rejected, secretB reads persisted data and adds a bucket.
   * 3) bob/secretC warm-restarts requesting alice's bucket: ownership check fails startup with HTTP 403.
   */
  @Test
  void bootstrapsInitialBucketsRotatesSecretsAndEnforcesOwnershipAcrossRestarts() throws Exception {
    Path dataDir = tempDir.resolve("local-ozone-s3-bootstrap");
    OzoneConfiguration conf = new OzoneConfiguration();
    ClientConfigForTesting.newBuilder(StorageUnit.MB).applyTo(conf);

    OzoneConfiguration webAdminConf = new OzoneConfiguration(conf);
    webAdminConf.setBoolean(S3GatewayConfigKeys.OZONE_S3G_WEBADMIN_HTTP_ENABLED_KEY, true);
    LocalOzoneClusterConfig initialConfig = LocalOzoneClusterConfig.builder(dataDir)
        .setS3AccessKey("alice")
        .setS3SecretKey("secretA-initial")
        .addBucket("app-data")
        .addBucket("app-logs:obs")
        .addBucket("warehouse:fso")
        .build();
    try (LocalOzoneCluster cluster = new LocalOzoneCluster(initialConfig, webAdminConf)) {
      cluster.start();

      assertEquals(BucketLayout.OBJECT_STORE, cluster.getS3BucketLayout("app-data"));
      assertEquals(BucketLayout.OBJECT_STORE, cluster.getS3BucketLayout("app-logs"));
      assertEquals(BucketLayout.FILE_SYSTEM_OPTIMIZED, cluster.getS3BucketLayout("warehouse"));
      assertEquals("ofs://127.0.0.1:" + cluster.getOmPort() + "/s3v", cluster.getOfsUri());

      String healthUrl = cluster.getS3HealthEndpoint();
      assertEquals(cluster.getS3Endpoint() + "/-/ready", healthUrl);
      HttpResult health = sendRawRequest(healthUrl, "GET", null, null);
      assertEquals(HttpURLConnection.HTTP_OK, health.status);
      assertEquals("READY", health.body.trim());

      // Opt-in s3g-web must never expose the local secret or its derived signing key on /conf or /jmx.
      assertNotNull(cluster.getS3WebAdminBoundAddress());
      String webBase = "http://127.0.0.1:" + cluster.getS3WebAdminBoundAddress().getPort();
      String derivedKeyHex = HexFormat.of().formatHex(deriveSigningKey(
          "secretA-initial", DATE_STAMP_FORMAT.format(Instant.now()), LocalOzoneClusterConfig.LOCAL_S3_REGION, "s3"));
      for (String path : new String[]{"/conf", "/conf?format=json", "/jmx", "/health/ready"}) {
        HttpResult adminResp = sendRawRequest(webBase + path, "GET", null, null);
        assertEquals(200, adminResp.status, path);
        assertFalse(adminResp.body.contains("secretA-initial"), "Secret leaked in " + path);
        assertFalse(adminResp.body.contains(derivedKeyHex), "Derived signing key leaked in " + path);
      }

      try (S3Client client = s3Client(cluster.getS3Endpoint(), "alice", "secretA-initial",
          LocalOzoneClusterConfig.LOCAL_S3_REGION, null)) {
        List<String> names = client.listBuckets().buckets().stream()
            .map(b -> b.name())
            .collect(Collectors.toList());
        assertTrue(names.containsAll(Arrays.asList("app-data", "app-logs", "warehouse")), names.toString());
        client.headBucket(b -> b.bucket("app-data").expectedBucketOwner("alice"));
        client.putObject(b -> b.bucket("app-data").key("persisted.txt"), RequestBody.fromString("kept"));
        client.putObject(b -> b.bucket("warehouse").key("tables/part-000.parquet"), RequestBody.fromString("fso-ok"));
      }
    }

    // Start #2: rotate secret for same access key alice.
    LocalOzoneClusterConfig rotatedConfig = LocalOzoneClusterConfig.builder(dataDir)
        .setS3AccessKey("alice")
        .setS3SecretKey("secretB-rotated")
        .addBucket("app-data")
        .addBucket("warehouse:fso")
        .addBucket("app-metrics")
        .build();
    try (LocalOzoneCluster restarted = new LocalOzoneCluster(rotatedConfig, conf)) {
      restarted.start();

      try (S3Client stale = s3Client(restarted.getS3Endpoint(), "alice", "secretA-initial",
          LocalOzoneClusterConfig.LOCAL_S3_REGION, null)) {
        S3Exception ex = assertThrows(S3Exception.class, stale::listBuckets);
        assertEquals(403, ex.statusCode());
        assertEquals("SignatureDoesNotMatch", ex.awsErrorDetails().errorCode());
      }

      try (S3Client client = s3Client(restarted.getS3Endpoint(), "alice", "secretB-rotated",
          LocalOzoneClusterConfig.LOCAL_S3_REGION, null)) {
        List<String> names = client.listBuckets().buckets().stream()
            .map(b -> b.name())
            .collect(Collectors.toList());
        assertTrue(names.containsAll(Arrays.asList("app-data", "app-logs", "warehouse", "app-metrics")),
            names.toString());
        assertEquals("kept",
            client.getObjectAsBytes(b -> b.bucket("app-data").key("persisted.txt")).asUtf8String());
        assertEquals("fso-ok",
            client.getObjectAsBytes(b -> b.bucket("warehouse").key("tables/part-000.parquet")).asUtf8String());
      }
    }

    // Start #3: different access key bob requesting alice's bucket fails ownership verification (HTTP 403).
    LocalOzoneClusterConfig mismatchConfig = LocalOzoneClusterConfig.builder(dataDir)
        .setS3AccessKey("bob")
        .setS3SecretKey("secretC-other")
        .addBucket("app-data")
        .build();
    try (LocalOzoneCluster mismatched = new LocalOzoneCluster(mismatchConfig, conf)) {
      IOException ownerError = assertThrows(IOException.class, mismatched::start);
      assertTrue(ownerError.getMessage().contains("HTTP 403"), ownerError.getMessage());
    }

    // Start #4: requesting :fso on an existing OBS bucket fails clearly with actual vs requested layout.
    LocalOzoneClusterConfig layoutConflictConfig = LocalOzoneClusterConfig.builder(dataDir)
        .setS3AccessKey("alice")
        .setS3SecretKey("secretB-rotated")
        .addBucket("app-data:fso")
        .build();
    try (LocalOzoneCluster layoutMismatch = new LocalOzoneCluster(layoutConflictConfig, conf)) {
      IOException layoutError = assertThrows(IOException.class, layoutMismatch::start);
      assertTrue(layoutError.getMessage().contains("app-data"), layoutError.getMessage());
      assertTrue(layoutError.getMessage().contains("OBJECT_STORE"), layoutError.getMessage());
      assertTrue(layoutError.getMessage().contains("fso"), layoutError.getMessage());
    }
  }

  /**
   * Exercises real local defaults without ClientConfigForTesting disabling PutBlock piggybacking,
   * verifying 0B, small, chunk-boundary (4 MiB), and multi-chunk (5 MiB) object integrity across
   * restart, as well as custom {@code ozone.s3g.volume.name} propagation into {@code OFS_URI}.
   */
  @Test
  void localDefaultsExercisePutBlockPiggybackingAndCustomS3VolumeAcrossRestart() throws Exception {
    Path dataDir = tempDir.resolve("local-ozone-s3-piggyback");
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set(OzoneConfigKeys.OZONE_S3_VOLUME_NAME, "customs3v");
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(dataDir)
        .addBucket("piggy-obs:obs")
        .addBucket("piggy-fso:fso")
        .build();

    SplittableRandom rng = new SplittableRandom(13L);
    byte[] empty = new byte[0];
    byte[] small = new byte[1024];
    byte[] boundary4m = new byte[4 * 1024 * 1024];
    byte[] multi5m = new byte[5 * 1024 * 1024];
    rng.nextBytes(small);
    rng.nextBytes(boundary4m);
    rng.nextBytes(multi5m);
    String smallHash = sha256Hex(small);
    String boundaryHash = sha256Hex(boundary4m);
    String multiHash = sha256Hex(multi5m);

    try (LocalOzoneCluster cluster = new LocalOzoneCluster(config, conf)) {
      LocalOzoneCluster.PreparedConfiguration prepared = cluster.prepareConfiguration();
      assertTrue(prepared.getConfiguration().getBoolean(
          LocalOzoneCluster.CLIENT_HBASE_ENHANCEMENTS_ALLOWED_KEY, false));
      assertTrue(prepared.getConfiguration().getBoolean(
          LocalOzoneCluster.CLIENT_STREAM_PUTBLOCK_PIGGYBACKING_KEY, false));
      cluster.start();

      assertEquals("ofs://127.0.0.1:" + cluster.getOmPort() + "/customs3v", cluster.getOfsUri());
      assertEquals(BucketLayout.OBJECT_STORE, cluster.getS3BucketLayout("piggy-obs"));
      assertEquals(BucketLayout.FILE_SYSTEM_OPTIMIZED, cluster.getS3BucketLayout("piggy-fso"));

      try (S3Client s3 = s3Client(cluster.getS3Endpoint(),
          LocalOzoneClusterConfig.LOCAL_S3_ACCESS_KEY, LocalOzoneClusterConfig.LOCAL_S3_SECRET_KEY,
          LocalOzoneClusterConfig.LOCAL_S3_REGION, null)) {
        s3.putObject(b -> b.bucket("piggy-obs").key("empty"), RequestBody.fromBytes(empty));
        s3.putObject(b -> b.bucket("piggy-obs").key("small"), RequestBody.fromBytes(small));
        s3.putObject(b -> b.bucket("piggy-obs").key("boundary-4m"), RequestBody.fromBytes(boundary4m));
        s3.putObject(b -> b.bucket("piggy-fso").key("dir/multi-5m"), RequestBody.fromBytes(multi5m));

        assertEquals(0, s3.getObjectAsBytes(b -> b.bucket("piggy-obs").key("empty")).asByteArray().length);
        assertEquals(smallHash, sha256Hex(s3.getObjectAsBytes(b -> b.bucket("piggy-obs").key("small")).asByteArray()));
        assertEquals(boundaryHash,
            sha256Hex(s3.getObjectAsBytes(b -> b.bucket("piggy-obs").key("boundary-4m")).asByteArray()));
        assertEquals(multiHash,
            sha256Hex(s3.getObjectAsBytes(b -> b.bucket("piggy-fso").key("dir/multi-5m")).asByteArray()));
      }
    }

    try (LocalOzoneCluster restarted = new LocalOzoneCluster(config, conf)) {
      restarted.start();
      try (S3Client s3 = s3Client(restarted.getS3Endpoint(),
          LocalOzoneClusterConfig.LOCAL_S3_ACCESS_KEY, LocalOzoneClusterConfig.LOCAL_S3_SECRET_KEY,
          LocalOzoneClusterConfig.LOCAL_S3_REGION, null)) {
        assertEquals(0, s3.getObjectAsBytes(b -> b.bucket("piggy-obs").key("empty")).asByteArray().length);
        assertEquals(smallHash, sha256Hex(s3.getObjectAsBytes(b -> b.bucket("piggy-obs").key("small")).asByteArray()));
        assertEquals(boundaryHash,
            sha256Hex(s3.getObjectAsBytes(b -> b.bucket("piggy-obs").key("boundary-4m")).asByteArray()));
        assertEquals(multiHash,
            sha256Hex(s3.getObjectAsBytes(b -> b.bucket("piggy-fso").key("dir/multi-5m")).asByteArray()));
      }
    }
  }

  @Test
  void localClusterRejectsLocalS3AuthWithOzoneSecurityEnabledBeforeTouchingStorage() throws Exception {
    Path dataDir = tempDir.resolve("secure-conflict");
    Files.createDirectories(dataDir);
    Path marker = dataDir.resolve("keep-me.txt");
    Files.writeString(marker, "intact", UTF_8);

    OzoneConfiguration secureConf = new OzoneConfiguration();
    secureConf.setBoolean(OzoneConfigKeys.OZONE_SECURITY_ENABLED_KEY, true);
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(dataDir)
        .setFormatMode(LocalOzoneClusterConfig.FormatMode.ALWAYS)
        .build();

    try (LocalOzoneCluster cluster = new LocalOzoneCluster(config, secureConf)) {
      IOException ex = assertThrows(IOException.class, cluster::prepareConfiguration);
      assertTrue(ex.getMessage().contains("ozone.security.enabled"), ex.getMessage());
    }
    assertTrue(Files.exists(marker), "FormatMode.ALWAYS must not wipe data dir when security validation fails");
  }

  private static void assertDefaultCorsPreflight(String objectUrl) throws Exception {
    HttpClient corsClient = HttpClient.newBuilder()
        .version(HttpClient.Version.HTTP_1_1)
        .connectTimeout(Duration.ofSeconds(5))
        .build();
    HttpResponse<String> corsOk = corsClient.send(
        HttpRequest.newBuilder(URI.create(objectUrl))
            .method("OPTIONS", HttpRequest.BodyPublishers.noBody())
            .header("Origin", "http://localhost:3000")
            .header("Access-Control-Request-Method", "PUT")
            .header("Access-Control-Request-Headers", "authorization, content-type")
            .build(),
        HttpResponse.BodyHandlers.ofString(UTF_8));
    assertEquals(204, corsOk.statusCode(), corsOk.body());
    assertEquals("http://localhost:3000", corsOk.headers().firstValue("Access-Control-Allow-Origin").orElse(null));

    HttpResponse<String> corsBad = corsClient.send(
        HttpRequest.newBuilder(URI.create(objectUrl))
            .method("OPTIONS", HttpRequest.BodyPublishers.noBody())
            .header("Origin", "http://localhost.evil.com")
            .header("Access-Control-Request-Method", "GET")
            .build(),
        HttpResponse.BodyHandlers.ofString(UTF_8));
    assertEquals(403, corsBad.statusCode(), corsBad.body());
    assertTrue(corsBad.headers().firstValue("Access-Control-Allow-Origin").isEmpty());
  }

  private static void assertBucketRoundTrip(String endpoint, String bucket, String accessKey, String secretKey) {
    try (S3Client s3 = s3Client(endpoint, accessKey, secretKey, LocalOzoneClusterConfig.LOCAL_S3_REGION, null)) {
      s3.createBucket(request -> request.bucket(bucket));
      assertTrue(s3.listBuckets().buckets().stream().anyMatch(b -> bucket.equals(b.name())));
    }
  }

  private static S3Client s3Client(String endpoint, String accessKey, String secretKey, String region,
      List<String> observedSha256Headers) {
    var builder = S3Client.builder()
        .endpointOverride(URI.create(endpoint))
        .region(Region.of(region))
        .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create(accessKey, secretKey)))
        .forcePathStyle(true);
    if (observedSha256Headers != null) {
      builder.overrideConfiguration(ClientOverrideConfiguration.builder()
          .addExecutionInterceptor(new ExecutionInterceptor() {
            @Override
            public void beforeTransmission(Context.BeforeTransmission context, ExecutionAttributes attrs) {
              context.httpRequest().firstMatchingHeader("x-amz-content-sha256")
                  .ifPresent(observedSha256Headers::add);
            }
          })
          .build());
    }
    return builder.build();
  }

  private static HttpResult sendTamperedSignedChunkPut(String endpoint, String bucket, String key,
      String accessKey, String secretKey, String region) throws Exception {
    URI uri = URI.create(endpoint + "/" + bucket + "/" + key);
    String hostHeader = uri.getHost() + ":" + uri.getPort();
    Instant now = Instant.now();
    String amzDate = AMZ_DATE_FORMAT.format(now);
    String dateStamp = DATE_STAMP_FORMAT.format(now);
    String scope = dateStamp + "/" + region + "/s3/aws4_request";
    String payloadHeader = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD";
    byte[] chunkData = "tampered-overwrite".getBytes(UTF_8);

    String canonicalRequest = "PUT\n/" + bucket + "/" + key + "\n\n"
        + "content-encoding:aws-chunked\n"
        + "host:" + hostHeader + "\n"
        + "x-amz-content-sha256:" + payloadHeader + "\n"
        + "x-amz-date:" + amzDate + "\n"
        + "x-amz-decoded-content-length:" + chunkData.length + "\n\n"
        + "content-encoding;host;x-amz-content-sha256;x-amz-date;x-amz-decoded-content-length\n"
        + payloadHeader;
    String stringToSign = "AWS4-HMAC-SHA256\n" + amzDate + "\n" + scope + "\n"
        + sha256Hex(canonicalRequest.getBytes(UTF_8));
    byte[] signingKey = deriveSigningKey(secretKey, dateStamp, region, "s3");
    String seedSig = HexFormat.of().formatHex(hmacSha256(signingKey, stringToSign));

    String chunkSts = "AWS4-HMAC-SHA256-PAYLOAD\n" + amzDate + "\n" + scope + "\n" + seedSig + "\n"
        + EMPTY_SHA256 + "\n" + sha256Hex(chunkData);
    String chunkSig = HexFormat.of().formatHex(hmacSha256(signingKey, chunkSts));
    String badChunkSig = (chunkSig.charAt(0) == '0' ? "1" : "0") + chunkSig.substring(1);
    String finalSts = "AWS4-HMAC-SHA256-PAYLOAD\n" + amzDate + "\n" + scope + "\n" + badChunkSig + "\n"
        + EMPTY_SHA256 + "\n" + EMPTY_SHA256;
    String finalSig = HexFormat.of().formatHex(hmacSha256(signingKey, finalSts));

    String wireBody = Integer.toHexString(chunkData.length) + ";chunk-signature=" + badChunkSig + "\r\n"
        + "tampered-overwrite\r\n"
        + "0;chunk-signature=" + finalSig + "\r\n\r\n";
    byte[] wireBytes = wireBody.getBytes(UTF_8);

    HttpURLConnection conn = (HttpURLConnection) uri.toURL().openConnection(Proxy.NO_PROXY);
    try {
      conn.setRequestMethod("PUT");
      conn.setDoOutput(true);
      conn.setFixedLengthStreamingMode(wireBytes.length);
      conn.setRequestProperty("Content-Encoding", "aws-chunked");
      conn.setRequestProperty("x-amz-content-sha256", payloadHeader);
      conn.setRequestProperty("x-amz-date", amzDate);
      conn.setRequestProperty("x-amz-decoded-content-length", String.valueOf(chunkData.length));
      conn.setRequestProperty("Authorization", "AWS4-HMAC-SHA256 Credential=" + accessKey + "/" + scope
          + ", SignedHeaders=content-encoding;host;x-amz-content-sha256;x-amz-date;x-amz-decoded-content-length"
          + ", Signature=" + seedSig);
      try (OutputStream out = conn.getOutputStream()) {
        out.write(wireBytes);
      }
      return readResponse(conn);
    } finally {
      conn.disconnect();
    }
  }

  private static HttpResult sendTamperedDeleteObjectsPost(String endpoint, String bucket, String key,
      String accessKey, String secretKey, String region) throws Exception {
    URI uri = URI.create(endpoint + "/" + bucket + "?delete");
    String hostHeader = uri.getHost() + ":" + uri.getPort();
    Instant now = Instant.now();
    String amzDate = AMZ_DATE_FORMAT.format(now);
    String dateStamp = DATE_STAMP_FORMAT.format(now);
    String scope = dateStamp + "/" + region + "/s3/aws4_request";

    byte[] signedXml = "<Delete><Object><Key>other-key</Key></Object></Delete>".getBytes(UTF_8);
    byte[] sentXml = ("<Delete><Object><Key>" + key + "</Key></Object></Delete>").getBytes(UTF_8);
    String signedHash = sha256Hex(signedXml);

    String canonicalRequest = "POST\n/" + bucket + "\ndelete=\n"
        + "host:" + hostHeader + "\n"
        + "x-amz-content-sha256:" + signedHash + "\n"
        + "x-amz-date:" + amzDate + "\n\n"
        + "host;x-amz-content-sha256;x-amz-date\n"
        + signedHash;
    String stringToSign = "AWS4-HMAC-SHA256\n" + amzDate + "\n" + scope + "\n"
        + sha256Hex(canonicalRequest.getBytes(UTF_8));
    byte[] signingKey = deriveSigningKey(secretKey, dateStamp, region, "s3");
    String signature = HexFormat.of().formatHex(hmacSha256(signingKey, stringToSign));

    HttpURLConnection conn = (HttpURLConnection) uri.toURL().openConnection(Proxy.NO_PROXY);
    try {
      conn.setRequestMethod("POST");
      conn.setDoOutput(true);
      conn.setFixedLengthStreamingMode(sentXml.length);
      conn.setRequestProperty("Content-Type", "application/xml");
      conn.setRequestProperty("x-amz-content-sha256", signedHash);
      conn.setRequestProperty("x-amz-date", amzDate);
      conn.setRequestProperty("Authorization", "AWS4-HMAC-SHA256 Credential=" + accessKey + "/" + scope
          + ", SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=" + signature);
      try (OutputStream out = conn.getOutputStream()) {
        out.write(sentXml);
      }
      return readResponse(conn);
    } finally {
      conn.disconnect();
    }
  }

  private static HttpResult sendRawRequest(String url, String method, String contentType, byte[] body)
      throws IOException {
    HttpURLConnection conn = (HttpURLConnection) URI.create(url).toURL().openConnection(Proxy.NO_PROXY);
    try {
      conn.setRequestMethod(method);
      if (contentType != null) {
        conn.setRequestProperty("Content-Type", contentType);
      }
      if (body != null) {
        conn.setDoOutput(true);
        conn.setFixedLengthStreamingMode(body.length);
        try (OutputStream out = conn.getOutputStream()) {
          out.write(body);
        }
      }
      return readResponse(conn);
    } finally {
      conn.disconnect();
    }
  }

  private static HttpResult readResponse(HttpURLConnection conn) throws IOException {
    int status = conn.getResponseCode();
    var stream = status >= 400 ? conn.getErrorStream() : conn.getInputStream();
    String body = stream == null ? "" : new String(stream.readAllBytes(), UTF_8);
    return new HttpResult(status, body);
  }

  private static String sha256Hex(byte[] data) throws Exception {
    return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(data));
  }

  private static byte[] hmacSha256(byte[] key, String data) throws Exception {
    Mac mac = Mac.getInstance("HmacSHA256");
    mac.init(new SecretKeySpec(key, "HmacSHA256"));
    return mac.doFinal(data.getBytes(UTF_8));
  }

  private static byte[] deriveSigningKey(String secret, String dateStamp, String region, String service)
      throws Exception {
    byte[] kDate = hmacSha256(("AWS4" + secret).getBytes(UTF_8), dateStamp);
    byte[] kRegion = hmacSha256(kDate, region);
    byte[] kService = hmacSha256(kRegion, service);
    return hmacSha256(kService, "aws4_request");
  }

  private record HttpResult(int status, String body) { }
}
