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
import static org.apache.hadoop.hdds.HddsConfigKeys.HDDS_DATANODE_CLIENT_BIND_HOST_KEY;
import static org.apache.hadoop.hdds.HddsConfigKeys.HDDS_DATANODE_HANDLER_COUNT_KEY;
import static org.apache.hadoop.hdds.HddsConfigKeys.HDDS_DATANODE_HTTP_ENABLED_KEY;
import static org.apache.hadoop.hdds.HddsConfigKeys.HDDS_DATANODE_READ_THREADPOOL_KEY;
import static org.apache.hadoop.hdds.HddsConfigKeys.HDDS_HEARTBEAT_INTERVAL;
import static org.apache.hadoop.hdds.HddsConfigKeys.HDDS_INITIAL_HEARTBEAT_INTERVAL;
import static org.apache.hadoop.hdds.HddsConfigKeys.HDDS_SCM_SAFEMODE_MIN_DATANODE;
import static org.apache.hadoop.hdds.HddsConfigKeys.HDDS_SCM_SAFEMODE_PIPELINE_CREATION;
import static org.apache.hadoop.hdds.HddsConfigKeys.HDDS_SCM_SAFEMODE_RULE_REFRESH_INTERVAL;
import static org.apache.hadoop.hdds.HddsConfigKeys.HDDS_SCM_WAIT_TIME_AFTER_SAFE_MODE_EXIT;
import static org.apache.hadoop.hdds.recon.ReconConfigKeys.OZONE_RECON_HTTP_ADDRESS_KEY;
import static org.apache.hadoop.hdds.recon.ReconConfigKeys.OZONE_RECON_TASK_SAFEMODE_WAIT_THRESHOLD;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.HDDS_CONTAINER_RATIS_ENABLED_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.HDDS_CONTAINER_RATIS_NUM_CONTAINER_OP_EXECUTORS_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.HDDS_CONTAINER_RATIS_NUM_WRITE_CHUNK_THREADS_PER_VOLUME;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.HDDS_DATANODE_DIR_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_BLOCK_HANDLER_COUNT_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_BLOCK_READ_THREADPOOL_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_CLIENT_ADDRESS_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_CLIENT_BIND_HOST_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_CLIENT_HANDLER_COUNT_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_CLIENT_READ_THREADPOOL_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_CONTAINER_SIZE;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_DATANODE_HANDLER_COUNT_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_DATANODE_READ_THREADPOOL_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_GRPC_BIND_HOST_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_HA_RATIS_LEADER_READY_CHECK_INTERVAL;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_HA_RATIS_SERVER_RPC_FIRST_ELECTION_TIMEOUT;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_HTTP_ENABLED_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_NAMES;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_RATIS_PORT_KEY;
import static org.apache.hadoop.ozone.OzoneConfigKeys.HDDS_CONTAINER_IPC_BIND_HOST_KEY;
import static org.apache.hadoop.ozone.OzoneConfigKeys.HDDS_CONTAINER_IPC_PORT;
import static org.apache.hadoop.ozone.OzoneConfigKeys.HDDS_CONTAINER_RATIS_ADMIN_PORT;
import static org.apache.hadoop.ozone.OzoneConfigKeys.HDDS_CONTAINER_RATIS_IPC_PORT;
import static org.apache.hadoop.ozone.OzoneConfigKeys.HDDS_CONTAINER_RATIS_SERVER_PORT;
import static org.apache.hadoop.ozone.OzoneConfigKeys.HDDS_DATANODE_METADATA_ROCKSDB_CACHE_SIZE;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_HTTP_POLICY_KEY;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_METADATA_DIRS;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_METADATA_STORE_ROCKSDB_CF_WRITE_BUFFER_SIZE;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_REPLICATION;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_REPLICATION_TYPE;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_SCM_BLOCK_SIZE;
import static org.apache.hadoop.ozone.container.common.statemachine.DatanodeConfiguration.HDDS_DATANODE_VOLUME_MIN_FREE_SPACE;
import static org.apache.hadoop.ozone.container.common.statemachine.DatanodeConfiguration.HDDS_DATANODE_VOLUME_MIN_FREE_SPACE_HARD_LIMIT_PERCENT;
import static org.apache.hadoop.ozone.container.common.statemachine.DatanodeConfiguration.HDDS_DATANODE_VOLUME_MIN_FREE_SPACE_PERCENT;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_ADDRESS_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_GRPC_PORT_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_HANDLER_COUNT_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_HTTP_BIND_HOST_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_HTTP_ENABLED_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_RATIS_MINIMUM_TIMEOUT_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_READ_THREADPOOL_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_S3_GPRC_SERVER_ENABLED;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_TRANSPORT_CLASS;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_SERVER_DEFAULT_REPLICATION_FORCE_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_SERVER_DEFAULT_REPLICATION_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_SERVER_DEFAULT_REPLICATION_TYPE_KEY;
import static org.apache.hadoop.ozone.recon.ReconServerConfigKeys.OZONE_RECON_HTTP_ENABLED_KEY;
import static org.apache.hadoop.ozone.s3.S3GatewayConfigKeys.OZONE_S3G_HTTPS_ADDRESS_KEY;
import static org.apache.hadoop.ozone.s3.S3GatewayConfigKeys.OZONE_S3G_HTTP_ADDRESS_KEY;
import static org.apache.hadoop.ozone.s3.S3GatewayConfigKeys.OZONE_S3G_HTTP_BIND_HOST_KEY;
import static org.apache.hadoop.ozone.s3.S3GatewayConfigKeys.OZONE_S3G_HTTP_ENABLED_KEY;
import static org.apache.hadoop.ozone.s3.S3GatewayConfigKeys.OZONE_S3G_STANDARD_STORAGE_CLASS_USE_CLIENT_DEFAULT_KEY;
import static org.apache.hadoop.ozone.s3.S3GatewayConfigKeys.OZONE_S3G_WEBADMIN_HTTP_ENABLED_KEY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Properties;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.hdds.client.ReplicationFactor;
import org.apache.hadoop.hdds.client.ReplicationType;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.SafeModeRuleStatusProto;
import org.apache.hadoop.hdds.scm.ha.RatisUtil;
import org.apache.hadoop.hdds.server.http.HttpConfig;
import org.apache.hadoop.ozone.container.replication.ReplicationServer;
import org.apache.ratis.conf.RaftProperties;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Tests for {@link LocalOzoneCluster}.
 */
class TestLocalOzoneCluster {

  private static final String METADATA_DIR_NAME = "metadata";
  private static final String PORTS_STATE_FILE_NAME = "ports.properties";

  @TempDir
  private Path tempDir;

  @Test
  void prepareConfigurationExposesPreparedPorts() throws Exception {
    Path dataDir = tempDir.resolve("local-ozone");
    LocalOzoneClusterConfig config =
        LocalOzoneClusterConfig.builder(dataDir).build();

    try (LocalOzoneCluster cluster = newCluster(config)) {
      LocalOzoneCluster.PreparedConfiguration prepared =
          cluster.prepareConfiguration();

      assertTrue(Files.isDirectory(metadataDir(dataDir)));
      assertTrue(Files.isRegularFile(portStateFile(dataDir)));
      assertTrue(prepared.getScmPort() > 0);
      assertTrue(prepared.getOmPort() > 0);
      assertTrue(prepared.getS3gPort() > 0);
    }
  }

  @Test
  void prepareConfigurationSkipsS3GatewayWhenDisabled() throws Exception {
    Path dataDir = tempDir.resolve("local-ozone");
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(dataDir).setS3gEnabled(false).build();

    try (LocalOzoneCluster cluster = newCluster(config)) {
      LocalOzoneCluster.PreparedConfiguration prepared = cluster.prepareConfiguration();

      assertEquals(-1, prepared.getS3gPort());
      assertEquals(-1, cluster.getS3gPort());
      assertEquals("", cluster.getS3Endpoint());
      assertEquals("", cluster.getS3HealthEndpoint());
    }
    assertFalse(loadPortState(dataDir).stringPropertyNames().stream().anyMatch(key -> key.startsWith("s3g.")));
  }

  @Test
  void prepareConfigurationCreatesBaseLayoutAndLocalDefaults()
      throws Exception {
    Path dataDir = tempDir.resolve("local-ozone");
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(dataDir)
        .setScmPort(9860)
        .setOmPort(9862)
        .setS3gPort(9878)
        .setDatanodes(2)
        .build();

    LocalOzoneCluster.PreparedConfiguration prepared = prepare(config);
    OzoneConfiguration conf = prepared.getConfiguration();

    assertTrue(Files.isDirectory(metadataDir(dataDir)));
    assertTrue(Files.isRegularFile(portStateFile(dataDir)));
    assertEquals(metadataDir(dataDir).toString(), conf.get(OZONE_METADATA_DIRS));
    assertEquals(ReplicationFactor.ONE.name(), conf.get(OZONE_REPLICATION));
    assertEquals(ReplicationType.STAND_ALONE.name(),
        conf.get(OZONE_REPLICATION_TYPE));
    assertEquals(ReplicationFactor.ONE.name(),
        conf.get(OZONE_SERVER_DEFAULT_REPLICATION_KEY));
    assertEquals(ReplicationType.STAND_ALONE.name(),
        conf.get(OZONE_SERVER_DEFAULT_REPLICATION_TYPE_KEY));
    assertFalse(conf.getBoolean(HDDS_CONTAINER_RATIS_ENABLED_KEY, true));
    assertFalse(conf.getBoolean(HDDS_SCM_SAFEMODE_PIPELINE_CREATION, true));
    assertEquals(2, conf.getInt(HDDS_SCM_SAFEMODE_MIN_DATANODE, 0));
    assertTrue(conf.get(OZONE_SCM_CLIENT_ADDRESS_KEY).endsWith(":9860"));
    assertTrue(conf.get(OZONE_OM_ADDRESS_KEY).endsWith(":9862"));
    assertTrue(conf.get(OZONE_S3G_HTTP_ADDRESS_KEY).endsWith(":9878"));
    assertTrue(conf.get(OZONE_S3G_HTTPS_ADDRESS_KEY).endsWith(":0"));
    assertTrue(conf.getBoolean(OZONE_S3G_STANDARD_STORAGE_CLASS_USE_CLIENT_DEFAULT_KEY, false));
    assertTrue(conf.getTrimmedStringCollection(OZONE_SCM_NAMES).iterator()
        .next().contains(":"));
    assertEquals(9860, prepared.getScmPort());
    assertEquals(9862, prepared.getOmPort());
    assertEquals(9878, prepared.getS3gPort());
  }

  @Test
  void s3AccessorsReportNoListenerBeforeStart() throws Exception {
    LocalOzoneClusterConfig config = defaultConfig();

    try (LocalOzoneCluster cluster = newCluster(config)) {
      assertTrue(config.isS3gEnabled());
      assertEquals(-1, cluster.getS3gPort());
      assertEquals("", cluster.getS3Endpoint());
      assertEquals("", cluster.getS3HealthEndpoint());
      assertNull(cluster.getS3gBoundAddress());
    }
  }

  @Test
  void prepareConfigurationSetsS3gHealthCheckProbeIntervalDefaultAndPreservesUserOverride() throws Exception {
    OzoneConfiguration conf = prepared(new OzoneConfiguration());
    assertEquals(LocalOzoneCluster.LOCAL_S3G_HEALTH_CHECK_PROBE_INTERVAL_DEFAULT,
        conf.get(LocalOzoneCluster.S3G_HEALTH_CHECK_PROBE_INTERVAL_KEY));

    OzoneConfiguration userSeed = new OzoneConfiguration();
    userSeed.set(LocalOzoneCluster.S3G_HEALTH_CHECK_PROBE_INTERVAL_KEY, "5s", "test-ozone-site.xml");
    assertEquals("5s", prepared(userSeed).get(LocalOzoneCluster.S3G_HEALTH_CHECK_PROBE_INTERVAL_KEY));
  }

  @Test
  void prepareConfigurationRejectsInvalidBucketsBeforeFormatDeletesDataDir() throws Exception {
    Path dataDir = tempDir.resolve("invalid-bucket-format");
    Path marker = writeMarker(dataDir, "keep me");

    LocalOzoneClusterConfig invalidName = LocalOzoneClusterConfig.builder(dataDir)
        .setFormatMode(LocalOzoneClusterConfig.FormatMode.ALWAYS)
        .addBucket("Invalid_Bucket")
        .build();
    assertPrepareFails(invalidName);
    assertTrue(Files.exists(marker), "format ALWAYS must not delete data dir on invalid bucket name");

    LocalOzoneClusterConfig blankName = LocalOzoneClusterConfig.builder(dataDir)
        .setFormatMode(LocalOzoneClusterConfig.FormatMode.ALWAYS)
        .addBucket("   ")
        .build();
    IOException blankError = assertPrepareFails(blankName);
    assertMessageContains(blankError, "must not be empty");
    assertTrue(Files.exists(marker));

    LocalOzoneClusterConfig withoutS3g = LocalOzoneClusterConfig.builder(dataDir)
        .setFormatMode(LocalOzoneClusterConfig.FormatMode.ALWAYS)
        .setS3gEnabled(false)
        .addBucket("valid-bucket")
        .build();
    IOException s3Error = assertPrepareFails(withoutS3g);
    assertMessageContains(s3Error, "S3 Gateway");
    assertTrue(Files.exists(marker));
  }

  @Test
  void prepareConfigurationRejectsInvalidEndpointFilesBeforeFormatDeletesDataDir() throws Exception {
    Path dataDir = tempDir.resolve("endpoint-validation");
    Path marker = writeMarker(dataDir, "keep me");

    LocalOzoneClusterConfig insideDataDir = LocalOzoneClusterConfig.builder(dataDir)
        .setFormatMode(LocalOzoneClusterConfig.FormatMode.ALWAYS)
        .setEndpointFile(dataDir.resolve("ozone.env"))
        .build();
    IOException insideError = assertPrepareFails(insideDataDir);
    assertMessageContains(insideError, "must not be inside");
    assertTrue(Files.exists(marker));

    Path existingDir = Files.createDirectories(tempDir.resolve("existing-endpoint-dir"));
    LocalOzoneClusterConfig dirConfig = LocalOzoneClusterConfig.builder(dataDir)
        .setFormatMode(LocalOzoneClusterConfig.FormatMode.ALWAYS)
        .setEndpointFile(existingDir)
        .build();
    IOException dirError = assertPrepareFails(dirConfig);
    assertMessageContains(dirError, "is a directory");
    assertTrue(Files.exists(marker));

    Path symlinkTarget = tempDir.resolve("target.env");
    Files.writeString(symlinkTarget, "existing", UTF_8);
    Path symlinkEndpoint = Files.createSymbolicLink(tempDir.resolve("link.env"), symlinkTarget);
    LocalOzoneClusterConfig symlinkConfig = LocalOzoneClusterConfig.builder(dataDir)
        .setFormatMode(LocalOzoneClusterConfig.FormatMode.ALWAYS)
        .setEndpointFile(symlinkEndpoint)
        .build();
    IOException symlinkError = assertPrepareFails(symlinkConfig);
    assertMessageContains(symlinkError, "symbolic link");
    assertTrue(Files.exists(marker));

    Path symlinkedDataParent = Files.createSymbolicLink(tempDir.resolve("alias-data-dir"), dataDir);
    LocalOzoneClusterConfig aliasConfig = LocalOzoneClusterConfig.builder(dataDir)
        .setFormatMode(LocalOzoneClusterConfig.FormatMode.ALWAYS)
        .setEndpointFile(symlinkedDataParent.resolve("nested/out.env"))
        .build();
    IOException aliasError = assertPrepareFails(aliasConfig);
    assertMessageContains(aliasError, "must not be inside");
    assertTrue(Files.exists(marker));

    Path fileAncestor = tempDir.resolve("not-a-dir.txt");
    Files.writeString(fileAncestor, "content", UTF_8);
    LocalOzoneClusterConfig fileAncestorConfig = LocalOzoneClusterConfig.builder(dataDir)
        .setFormatMode(LocalOzoneClusterConfig.FormatMode.ALWAYS)
        .setEndpointFile(fileAncestor.resolve("missing/endpoints.env"))
        .build();
    IOException ancestorError = assertPrepareFails(fileAncestorConfig);
    assertMessageContains(ancestorError, "is not a directory");
    assertTrue(Files.exists(marker));

    Path danglingLink = Files.createSymbolicLink(tempDir.resolve("dangling-link"),
        dataDir.resolve("nonexistent-subdir"));
    LocalOzoneClusterConfig danglingConfig = LocalOzoneClusterConfig.builder(dataDir)
        .setFormatMode(LocalOzoneClusterConfig.FormatMode.ALWAYS)
        .setEndpointFile(danglingLink.resolve("endpoints.env"))
        .build();
    IOException danglingError = assertPrepareFails(danglingConfig);
    assertMessageContains(danglingError, "dangling symbolic link");
    assertTrue(Files.exists(marker));
  }

  @Test
  void localS3BucketProvisionerSignsAndResolvesAddressesDeterministically() throws Exception {
    LocalS3BucketProvisioner provisioner = new LocalS3BucketProvisioner("admin", "admin123", "us-east-1");
    String putAuth = provisioner.buildAuthorizationHeader(
        "PUT", "/app-data", "127.0.0.1:9878", "20261229T120000Z", "20261229", null);
    assertEquals("AWS4-HMAC-SHA256 Credential=admin/20261229/us-east-1/s3/aws4_request, "
        + "SignedHeaders=host;x-amz-content-sha256;x-amz-date, "
        + "Signature=831d08a0f19c8eb893ecbb2b5429ad2dbd9a7c619fbbe2402258f131e87fef87", putAuth);

    String headAuth = provisioner.buildAuthorizationHeader(
        "HEAD", "/app-data", "localhost:9878", "20261229T120000Z", "20261229", "admin");
    assertEquals("AWS4-HMAC-SHA256 Credential=admin/20261229/us-east-1/s3/aws4_request, "
        + "SignedHeaders=host;x-amz-content-sha256;x-amz-date;x-amz-expected-bucket-owner, "
        + "Signature=b69ab1cf456badb102d3ed4db212af59ce15386cdd9d216f4cb9c51ac9e2e4bd", headAuth);

    InetSocketAddress loopbackV4 = new InetSocketAddress(InetAddress.getByAddress(new byte[] {127, 0, 0, 1}), 9878);
    assertEquals("localhost", LocalS3BucketProvisioner.resolveRequestHost(loopbackV4, "localhost"));
    assertEquals("127.0.0.1", LocalS3BucketProvisioner.resolveRequestHost(loopbackV4, "0.0.0.0"));

    InetAddress wildcardV4 = LocalS3BucketProvisioner.resolveTargetAddress(
        new InetSocketAddress(InetAddress.getByAddress(new byte[] {0, 0, 0, 0}), 9878));
    assertEquals("127.0.0.1", LocalS3BucketProvisioner.formatUrlHost(wildcardV4));

    InetAddress wildcardV6 = LocalS3BucketProvisioner.resolveTargetAddress(
        new InetSocketAddress(InetAddress.getByName("::"), 9878));
    assertEquals("[0:0:0:0:0:0:0:1]", LocalS3BucketProvisioner.formatUrlHost(wildcardV6));
  }

  @Test
  void prepareConfigurationRejectsDisabledS3GatewayHttpListener() {
    OzoneConfiguration seed = new OzoneConfiguration();
    seed.setBoolean(OZONE_S3G_HTTP_ENABLED_KEY, false);

    IOException error = assertPrepareFails(seed);

    assertMessageContains(error, OZONE_S3G_HTTP_ENABLED_KEY);
  }

  @ParameterizedTest
  @EnumSource(HttpConfig.Policy.class)
  void prepareConfigurationChecksHttpPolicyForS3Gateway(HttpConfig.Policy policy) throws Exception {
    OzoneConfiguration seed = new OzoneConfiguration();
    seed.set(OZONE_HTTP_POLICY_KEY, policy.name(), "test-ozone-site.xml");

    if (policy.isHttpEnabled()) {
      prepared(seed);
    } else {
      IOException error = assertPrepareFails(seed);
      assertMessageContains(error, OZONE_HTTP_POLICY_KEY);
      assertMessageContains(error, "test-ozone-site.xml");
    }
    LocalOzoneClusterConfig withoutS3g =
        LocalOzoneClusterConfig.builder(tempDir.resolve("without-s3g")).setS3gEnabled(false).build();
    try (LocalOzoneCluster cluster = new LocalOzoneCluster(withoutS3g, seed)) {
      cluster.prepareConfiguration();
    }
  }

  @Test
  void prepareConfigurationAppliesSmallFilesystemDefaultsAndPreservesUserOverrides() throws Exception {
    OzoneConfiguration seed = new OzoneConfiguration();
    // Test classpath's container-service ozone-site.xml sets min.free.space=0MB; unset it to exercise default path.
    seed.unset(HDDS_DATANODE_VOLUME_MIN_FREE_SPACE);

    OzoneConfiguration conf = prepared(seed);

    assertEquals(LocalOzoneCluster.LOCAL_CONTAINER_SIZE_DEFAULT, conf.get(OZONE_SCM_CONTAINER_SIZE));
    assertEquals(LocalOzoneCluster.LOCAL_BLOCK_SIZE_DEFAULT, conf.get(OZONE_SCM_BLOCK_SIZE));
    assertEquals(LocalOzoneCluster.LOCAL_MIN_FREE_SPACE_DEFAULT, conf.get(HDDS_DATANODE_VOLUME_MIN_FREE_SPACE));
    assertEquals("0", conf.get(HDDS_DATANODE_VOLUME_MIN_FREE_SPACE_PERCENT));
    assertEquals("0", conf.get(HDDS_DATANODE_VOLUME_MIN_FREE_SPACE_HARD_LIMIT_PERCENT));

    OzoneConfiguration userSeed = new OzoneConfiguration();
    userSeed.set(OZONE_SCM_CONTAINER_SIZE, "2GB", "test-ozone-site.xml");
    userSeed.set(OZONE_SCM_BLOCK_SIZE, "128MB", "test-ozone-site.xml");
    userSeed.set(HDDS_DATANODE_VOLUME_MIN_FREE_SPACE, "256MB", "test-ozone-site.xml");

    OzoneConfiguration userConf = prepared(userSeed);

    assertEquals("2GB", userConf.get(OZONE_SCM_CONTAINER_SIZE));
    assertEquals("128MB", userConf.get(OZONE_SCM_BLOCK_SIZE));
    assertEquals("256MB", userConf.get(HDDS_DATANODE_VOLUME_MIN_FREE_SPACE));
  }

  @Test
  void validateAvailableDiskSpaceRejectsInsufficientCapacityAndAcceptsSmallDisk() throws Exception {
    OzoneConfiguration seed = new OzoneConfiguration();
    seed.unset(HDDS_DATANODE_VOLUME_MIN_FREE_SPACE);
    OzoneConfiguration conf = prepared(seed);
    long oneGiB = 1024L * 1024L * 1024L;

    // 4 GiB disk with 3.7 GiB usable succeeds under local defaults (needs > 1.5 GiB).
    LocalOzoneCluster.validateAvailableDiskSpace(tempDir, conf, 4 * oneGiB, (long) (3.7 * oneGiB));

    // 1.5 GiB usable fails fast with an actionable message on fresh storage.
    IOException error = assertThrows(IOException.class,
        () -> LocalOzoneCluster.validateAvailableDiskSpace(tempDir, conf, 4 * oneGiB, (long) (1.5 * oneGiB)));
    assertMessageContains(error, "Insufficient free disk space");
    assertMessageContains(error, OZONE_SCM_CONTAINER_SIZE);

    // An already-initialized cluster is still allowed to restart when space is tight (warns only).
    LocalOzoneCluster.validateAvailableDiskSpace(tempDir, conf, 4 * oneGiB, (long) (1.2 * oneGiB), true);
  }

  @Test
  void blockSizeExceedingContainerSizeIsRejectedBeforeFormatDeletesDataDir() throws Exception {
    Path dataDir = tempDir.resolve("oversized-block");
    Path marker = writeMarker(dataDir, "keep me");
    OzoneConfiguration seed = new OzoneConfiguration();
    seed.set(OZONE_SCM_BLOCK_SIZE, "1536MB", "test-ozone-site.xml");
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(dataDir)
        .setFormatMode(LocalOzoneClusterConfig.FormatMode.ALWAYS)
        .build();

    IOException error = assertPrepareFails(config, seed);

    assertMessageContains(error, OZONE_SCM_BLOCK_SIZE);
    assertMessageContains(error, OZONE_SCM_CONTAINER_SIZE);
    assertTrue(Files.exists(marker),
        "format ALWAYS must not delete existing data when block/container sizing is invalid");
  }

  @Test
  void prepareConfigurationAppliesStartupPollDefaultsAndPreservesUserOverrides() throws Exception {
    OzoneConfiguration conf = prepared(new OzoneConfiguration());

    assertEquals(LocalOzoneCluster.LOCAL_INITIAL_HEARTBEAT_INTERVAL_DEFAULT,
        conf.get(HDDS_INITIAL_HEARTBEAT_INTERVAL));
    assertEquals(LocalOzoneCluster.LOCAL_SAFEMODE_REFRESH_INTERVAL_DEFAULT,
        conf.get(HDDS_SCM_SAFEMODE_RULE_REFRESH_INTERVAL));
    assertEquals(LocalOzoneCluster.LOCAL_SCM_LEADER_READY_CHECK_INTERVAL_DEFAULT,
        conf.get(OZONE_SCM_HA_RATIS_LEADER_READY_CHECK_INTERVAL));
    assertEquals(LocalOzoneCluster.LOCAL_SCM_FIRST_ELECTION_TIMEOUT_DEFAULT,
        conf.get(OZONE_SCM_HA_RATIS_SERVER_RPC_FIRST_ELECTION_TIMEOUT));
    assertEquals(LocalOzoneCluster.LOCAL_OM_FIRST_ELECTION_TIMEOUT_MIN_DEFAULT,
        conf.get(LocalOzoneCluster.OM_FIRST_ELECTION_TIMEOUT_MIN_KEY));
    assertEquals(LocalOzoneCluster.LOCAL_OM_FIRST_ELECTION_TIMEOUT_MAX_DEFAULT,
        conf.get(LocalOzoneCluster.OM_FIRST_ELECTION_TIMEOUT_MAX_KEY));

    OzoneConfiguration userSeed = new OzoneConfiguration();
    userSeed.set(HDDS_INITIAL_HEARTBEAT_INTERVAL, "750ms", "test-ozone-site.xml");
    userSeed.set(HDDS_SCM_SAFEMODE_RULE_REFRESH_INTERVAL, "2s", "test-ozone-site.xml");
    userSeed.set(OZONE_SCM_HA_RATIS_LEADER_READY_CHECK_INTERVAL, "500ms", "test-ozone-site.xml");
    userSeed.set(OZONE_SCM_HA_RATIS_SERVER_RPC_FIRST_ELECTION_TIMEOUT, "2s", "test-ozone-site.xml");
    userSeed.set(LocalOzoneCluster.OM_FIRST_ELECTION_TIMEOUT_MIN_KEY, "400ms", "test-ozone-site.xml");
    userSeed.set(LocalOzoneCluster.OM_FIRST_ELECTION_TIMEOUT_MAX_KEY, "600ms", "test-ozone-site.xml");

    OzoneConfiguration userConf = prepared(userSeed);

    assertEquals("750ms", userConf.get(HDDS_INITIAL_HEARTBEAT_INTERVAL));
    assertEquals("2s", userConf.get(HDDS_SCM_SAFEMODE_RULE_REFRESH_INTERVAL));
    assertEquals("500ms", userConf.get(OZONE_SCM_HA_RATIS_LEADER_READY_CHECK_INTERVAL));
    assertEquals("2s", userConf.get(OZONE_SCM_HA_RATIS_SERVER_RPC_FIRST_ELECTION_TIMEOUT));
    assertEquals("400ms", userConf.get(LocalOzoneCluster.OM_FIRST_ELECTION_TIMEOUT_MIN_KEY));
    assertEquals("600ms", userConf.get(LocalOzoneCluster.OM_FIRST_ELECTION_TIMEOUT_MAX_KEY));
  }

  @Test
  void prepareConfigurationHandlesPartialFirstElectionOverridesAndRejectsInvertedRanges() throws Exception {
    OzoneConfiguration scmMinOnlySeed = new OzoneConfiguration();
    scmMinOnlySeed.set(LocalOzoneCluster.SCM_FIRST_ELECTION_TIMEOUT_MIN_KEY, "500ms", "test-ozone-site.xml");
    OzoneConfiguration scmMinOnlyConf = prepared(scmMinOnlySeed);
    RaftProperties scmProps = RatisUtil.newRaftProperties(scmMinOnlyConf);
    assertEquals("500ms", scmProps.get("raft.server.rpc.first-election.timeout.min"));
    assertEquals("1200ms", scmProps.get("raft.server.rpc.first-election.timeout.max"));

    OzoneConfiguration omMinOnlySeed = new OzoneConfiguration();
    omMinOnlySeed.set(LocalOzoneCluster.OM_FIRST_ELECTION_TIMEOUT_MIN_KEY, "400ms", "test-ozone-site.xml");
    OzoneConfiguration omMinOnlyConf = prepared(omMinOnlySeed);
    assertEquals("400ms", omMinOnlyConf.get(LocalOzoneCluster.OM_FIRST_ELECTION_TIMEOUT_MIN_KEY));
    assertNull(omMinOnlyConf.get(LocalOzoneCluster.OM_FIRST_ELECTION_TIMEOUT_MAX_KEY));

    Path dataDir = tempDir.resolve("inverted-om-election");
    Path marker = writeMarker(dataDir, "keep me");
    OzoneConfiguration invertedOmSeed = new OzoneConfiguration();
    invertedOmSeed.set(LocalOzoneCluster.OM_FIRST_ELECTION_TIMEOUT_MAX_KEY, "500ms", "test-ozone-site.xml");
    LocalOzoneClusterConfig formatAlways = LocalOzoneClusterConfig.builder(dataDir)
        .setFormatMode(LocalOzoneClusterConfig.FormatMode.ALWAYS)
        .build();
    IOException omError = assertPrepareFails(formatAlways, invertedOmSeed);
    assertMessageContains(omError, "OM Ratis first-election timeout range");
    assertTrue(Files.exists(marker), "format ALWAYS must not delete data dir on inverted Ratis range");

    OzoneConfiguration invertedScmSeed = new OzoneConfiguration();
    invertedScmSeed.set(LocalOzoneCluster.SCM_FIRST_ELECTION_TIMEOUT_MIN_KEY, "1500ms", "test-ozone-site.xml");
    IOException scmError = assertPrepareFails(formatAlways, invertedScmSeed);
    assertMessageContains(scmError, "SCM Ratis first-election timeout range");
    assertTrue(Files.exists(marker));
  }

  @Test
  void executeWithinStartupTimeoutFailsImmediatelyOnExpiredBudgetAndReportsTotalTimeout() {
    AtomicBoolean ran = new AtomicBoolean();
    IOException error = assertThrows(IOException.class,
        () -> LocalOzoneCluster.executeWithinStartupTimeout("S3 Gateway", () -> {
          ran.set(true);
          return 0;
        }, () -> { }, Duration.ZERO, Duration.ofMinutes(2)));

    assertMessageContains(error, "S3 Gateway");
    assertMessageContains(error, "PT2M");
    assertFalse(ran.get());
  }

  @Test
  void executeWithinStartupTimeoutHandlesOverflowingDuration() throws Exception {
    assertEquals(7, LocalOzoneCluster.executeWithinStartupTimeout("S3 Gateway", () -> 7,
        () -> { }, Duration.ofHours(2_562_047_788_015_215L)));
  }

  @Test
  void remainingTimeoutTracksPositiveAndExpiredBudgets() {
    long now = System.nanoTime();
    Duration positive = LocalOzoneCluster.remainingTimeout(now, Duration.ofSeconds(30));
    assertTrue(positive.compareTo(Duration.ZERO) > 0 && positive.compareTo(Duration.ofSeconds(30)) <= 0);
    assertEquals(Duration.ZERO, LocalOzoneCluster.remainingTimeout(
        now - TimeUnit.SECONDS.toNanos(10), Duration.ofSeconds(1)));
  }

  @Test
  void waitForReadinessRejectsExpiredOverallDeadlineEvenWhenBlockerIsClear() {
    TimeoutException error = assertThrows(TimeoutException.class,
        () -> LocalOzoneCluster.waitForReadiness(() -> null, "Ozone cluster", Duration.ZERO, Duration.ofMinutes(2)));

    assertMessageContains(error, "PT2M");
  }

  @Test
  void prepareConfigurationAppliesFootprintDefaultsAndPreservesUserOverrides() throws Exception {
    OzoneConfiguration conf = prepared(new OzoneConfiguration());

    assertEquals(4, conf.getInt(OZONE_OM_HANDLER_COUNT_KEY, 0));
    assertEquals(1, conf.getInt(OZONE_OM_READ_THREADPOOL_KEY, 0));
    assertEquals(2, conf.getInt(OZONE_SCM_CLIENT_HANDLER_COUNT_KEY, 0));
    assertEquals(1, conf.getInt(OZONE_SCM_CLIENT_READ_THREADPOOL_KEY, 0));
    assertEquals(2, conf.getInt(OZONE_SCM_BLOCK_HANDLER_COUNT_KEY, 0));
    assertEquals(1, conf.getInt(OZONE_SCM_BLOCK_READ_THREADPOOL_KEY, 0));
    assertEquals(2, conf.getInt(OZONE_SCM_DATANODE_HANDLER_COUNT_KEY, 0));
    assertEquals(1, conf.getInt(OZONE_SCM_DATANODE_READ_THREADPOOL_KEY, 0));
    assertEquals(1, conf.getInt(HDDS_DATANODE_HANDLER_COUNT_KEY, 0));
    assertEquals(1, conf.getInt(HDDS_DATANODE_READ_THREADPOOL_KEY, 0));
    assertFalse(conf.getBoolean(OZONE_OM_S3_GPRC_SERVER_ENABLED, true));
    assertFalse(conf.getBoolean(OZONE_SCM_HTTP_ENABLED_KEY, true));
    assertFalse(conf.getBoolean(OZONE_OM_HTTP_ENABLED_KEY, true));
    assertFalse(conf.getBoolean(HDDS_DATANODE_HTTP_ENABLED_KEY, true));
    assertFalse(conf.getBoolean(OZONE_S3G_WEBADMIN_HTTP_ENABLED_KEY, true));
    assertEquals(2, conf.getInt(HDDS_CONTAINER_RATIS_NUM_WRITE_CHUNK_THREADS_PER_VOLUME, 0));
    assertEquals(2, conf.getInt(HDDS_CONTAINER_RATIS_NUM_CONTAINER_OP_EXECUTORS_KEY, 0));
    assertEquals(4, conf.getInt(LocalOzoneCluster.DATANODE_READ_CHUNK_THREADS_PER_VOLUME_KEY, 0));
    assertEquals(LocalOzoneCluster.LOCAL_DATANODE_ROCKSDB_CACHE_SIZE_DEFAULT,
        conf.get(HDDS_DATANODE_METADATA_ROCKSDB_CACHE_SIZE));
    assertEquals(LocalOzoneCluster.LOCAL_ROCKSDB_WRITE_BUFFER_SIZE_DEFAULT,
        conf.get(OZONE_METADATA_STORE_ROCKSDB_CF_WRITE_BUFFER_SIZE));
    assertTrue(conf.getBoolean(LocalOzoneCluster.CLIENT_HBASE_ENHANCEMENTS_ALLOWED_KEY, false));
    assertTrue(conf.getBoolean(LocalOzoneCluster.CLIENT_STREAM_PUTBLOCK_PIGGYBACKING_KEY, false));
    assertTrue(conf.getBoolean(LocalOzoneCluster.CLIENT_STREAM_READBLOCK_ENABLE_KEY, false));
    assertEquals(LocalOzoneCluster.LOCAL_CLIENT_STREAM_BUFFER_INCREMENT_DEFAULT,
        conf.get(LocalOzoneCluster.CLIENT_STREAM_BUFFER_INCREMENT_KEY));
    assertTrue(conf.getBoolean(OZONE_SERVER_DEFAULT_REPLICATION_FORCE_KEY, false));
    assertFalse(conf.getBoolean(LocalOzoneCluster.OM_RATIS_LOG_UNSAFE_FLUSH_KEY, true));
    assertFalse(conf.getBoolean(LocalOzoneCluster.SCM_RATIS_LOG_UNSAFE_FLUSH_KEY, true));

    OzoneConfiguration userSeed = new OzoneConfiguration();
    userSeed.set(OZONE_OM_HANDLER_COUNT_KEY, "16", "test-ozone-site.xml");
    // Keep default Hadoop RPC transport so setIfUnset is exercised on OZONE_OM_S3_GPRC_SERVER_ENABLED.
    userSeed.set(OZONE_OM_S3_GPRC_SERVER_ENABLED, "true", "test-ozone-site.xml");
    userSeed.set(OZONE_SCM_HTTP_ENABLED_KEY, "true", "test-ozone-site.xml");
    userSeed.set(OZONE_OM_HTTP_ENABLED_KEY, "true", "test-ozone-site.xml");
    userSeed.set(HDDS_DATANODE_HTTP_ENABLED_KEY, "true", "test-ozone-site.xml");
    userSeed.set(OZONE_S3G_WEBADMIN_HTTP_ENABLED_KEY, "true", "test-ozone-site.xml");
    userSeed.set(OZONE_SERVER_DEFAULT_REPLICATION_FORCE_KEY, "false", "test-ozone-site.xml");
    userSeed.set(LocalOzoneCluster.CLIENT_STREAM_READBLOCK_ENABLE_KEY, "false", "test-ozone-site.xml");
    userSeed.set(LocalOzoneCluster.CLIENT_STREAM_BUFFER_INCREMENT_KEY, "0B", "test-ozone-site.xml");

    OzoneConfiguration userConf = prepared(userSeed);

    assertEquals(16, userConf.getInt(OZONE_OM_HANDLER_COUNT_KEY, 0));
    assertTrue(userConf.getBoolean(OZONE_OM_S3_GPRC_SERVER_ENABLED, false));
    assertTrue(userConf.getBoolean(OZONE_SCM_HTTP_ENABLED_KEY, false));
    assertTrue(userConf.getBoolean(OZONE_OM_HTTP_ENABLED_KEY, false));
    assertTrue(userConf.getBoolean(HDDS_DATANODE_HTTP_ENABLED_KEY, false));
    assertTrue(userConf.getBoolean(OZONE_S3G_WEBADMIN_HTTP_ENABLED_KEY, false));
    assertFalse(userConf.getBoolean(OZONE_SERVER_DEFAULT_REPLICATION_FORCE_KEY, true));
    assertFalse(userConf.getBoolean(LocalOzoneCluster.CLIENT_STREAM_READBLOCK_ENABLE_KEY, true));
    assertEquals("0B", userConf.get(LocalOzoneCluster.CLIENT_STREAM_BUFFER_INCREMENT_KEY));
  }

  @Test
  void configureLocalRatisNettyEventLoopThreadsSetsDefaultAndRespectsUserOverride() {
    String key = LocalOzoneCluster.RATIS_NETTY_EVENT_LOOP_THREADS_KEY;
    String previous = System.getProperty(key);
    try {
      System.clearProperty(key);
      LocalOzoneCluster.configureLocalRatisNettyEventLoopThreads();
      assertEquals(LocalOzoneCluster.LOCAL_RATIS_NETTY_EVENT_LOOP_THREADS_DEFAULT, System.getProperty(key));

      System.setProperty(key, "8");
      LocalOzoneCluster.configureLocalRatisNettyEventLoopThreads();
      assertEquals("8", System.getProperty(key));
    } finally {
      if (previous == null) {
        System.clearProperty(key);
      } else {
        System.setProperty(key, previous);
      }
    }
  }

  @Test
  void prepareConfigurationAppliesDurabilityProfileAndRespectsClientOverrides() throws Exception {
    LocalOzoneClusterConfig ephemeralConfig = LocalOzoneClusterConfig.builder(tempDir.resolve("ephemeral-relaxed"))
        .setEphemeral(true)
        .build();
    assertEquals(LocalOzoneClusterConfig.DurabilityMode.RELAXED, ephemeralConfig.getDurabilityMode());
    OzoneConfiguration ephemeralConf = prepare(ephemeralConfig).getConfiguration();
    assertTrue(ephemeralConf.getBoolean(LocalOzoneCluster.OM_RATIS_LOG_UNSAFE_FLUSH_KEY, false));
    assertTrue(ephemeralConf.getBoolean(LocalOzoneCluster.SCM_RATIS_LOG_UNSAFE_FLUSH_KEY, false));
    assertTrue(Boolean.parseBoolean(RatisUtil.newRaftProperties(ephemeralConf)
        .get("raft.server.log.unsafe-flush.enabled")));

    LocalOzoneClusterConfig ephemeralStandard = LocalOzoneClusterConfig.builder(tempDir.resolve("ephemeral-standard"))
        .setEphemeral(true)
        .setDurabilityMode(LocalOzoneClusterConfig.DurabilityMode.STANDARD)
        .build();
    OzoneConfiguration ephemeralStandardConf = prepare(ephemeralStandard).getConfiguration();
    assertFalse(ephemeralStandardConf.getBoolean(LocalOzoneCluster.OM_RATIS_LOG_UNSAFE_FLUSH_KEY, true));
    assertFalse(ephemeralStandardConf.getBoolean(LocalOzoneCluster.SCM_RATIS_LOG_UNSAFE_FLUSH_KEY, true));

    // Standard durability rejects user unsafe-flush=true before format ALWAYS deletes storage.
    Path standardConflictDir = tempDir.resolve("standard-conflict");
    Path standardMarker = writeMarker(standardConflictDir, "keep-standard");
    OzoneConfiguration unsafeSeed = new OzoneConfiguration();
    unsafeSeed.set(LocalOzoneCluster.OM_RATIS_LOG_UNSAFE_FLUSH_KEY, "true", "test-ozone-site.xml");
    LocalOzoneClusterConfig standardAlways = LocalOzoneClusterConfig.builder(standardConflictDir)
        .setFormatMode(LocalOzoneClusterConfig.FormatMode.ALWAYS)
        .setDurabilityMode(LocalOzoneClusterConfig.DurabilityMode.STANDARD)
        .build();
    IOException standardErr = assertPrepareFails(standardAlways, unsafeSeed);
    assertMessageContains(standardErr, LocalOzoneCluster.OM_RATIS_LOG_UNSAFE_FLUSH_KEY);
    assertTrue(Files.exists(standardMarker));

    // Relaxed durability rejects mutually exclusive async-flush=true before format ALWAYS deletes storage.
    Path relaxedConflictDir = tempDir.resolve("relaxed-conflict");
    Path relaxedMarker = writeMarker(relaxedConflictDir, "keep-relaxed");
    OzoneConfiguration asyncSeed = new OzoneConfiguration();
    asyncSeed.set(LocalOzoneCluster.SCM_RATIS_LOG_ASYNC_FLUSH_KEY, "true", "test-ozone-site.xml");
    LocalOzoneClusterConfig relaxedAlways = LocalOzoneClusterConfig.builder(relaxedConflictDir)
        .setFormatMode(LocalOzoneClusterConfig.FormatMode.ALWAYS)
        .setDurabilityMode(LocalOzoneClusterConfig.DurabilityMode.RELAXED)
        .build();
    IOException relaxedErr = assertPrepareFails(relaxedAlways, asyncSeed);
    assertMessageContains(relaxedErr, LocalOzoneCluster.SCM_RATIS_LOG_ASYNC_FLUSH_KEY);
    assertTrue(Files.exists(relaxedMarker));

    LocalOzoneClusterConfig persistentRelaxed = LocalOzoneClusterConfig.builder(tempDir.resolve("persistent-relaxed"))
        .setDurabilityMode(LocalOzoneClusterConfig.DurabilityMode.RELAXED)
        .build();
    OzoneConfiguration persistentRelaxedConf = prepare(persistentRelaxed).getConfiguration();
    assertTrue(persistentRelaxedConf.getBoolean(LocalOzoneCluster.OM_RATIS_LOG_UNSAFE_FLUSH_KEY, false));
    assertTrue(persistentRelaxedConf.getBoolean(LocalOzoneCluster.SCM_RATIS_LOG_UNSAFE_FLUSH_KEY, false));

    // User disabling hbase.enhancements.allowed must suppress local piggybacking without warnings.
    OzoneConfiguration disabledEnhancementsSeed = new OzoneConfiguration();
    disabledEnhancementsSeed.set(LocalOzoneCluster.CLIENT_HBASE_ENHANCEMENTS_ALLOWED_KEY, "false",
        "test-ozone-site.xml");
    OzoneConfiguration disabledEnhancementsConf = prepared(disabledEnhancementsSeed);
    assertFalse(disabledEnhancementsConf.getBoolean(LocalOzoneCluster.CLIENT_HBASE_ENHANCEMENTS_ALLOWED_KEY, true));
    assertFalse(disabledEnhancementsConf.getBoolean(LocalOzoneCluster.CLIENT_STREAM_PUTBLOCK_PIGGYBACKING_KEY, false));

    // When user sets stream.buffer.size <= 256KB, local must NOT inject an invalid 256KB buffer.increment.
    OzoneConfiguration smallStreamSeed = new OzoneConfiguration();
    smallStreamSeed.set(LocalOzoneCluster.CLIENT_STREAM_BUFFER_SIZE_KEY, "256KB", "test-ozone-site.xml");
    OzoneConfiguration smallStreamConf = prepared(smallStreamSeed);
    assertEquals("256KB", smallStreamConf.get(LocalOzoneCluster.CLIENT_STREAM_BUFFER_SIZE_KEY));
    assertEquals("0B", smallStreamConf.get(LocalOzoneCluster.CLIENT_STREAM_BUFFER_INCREMENT_KEY, "0B"));

    // Explicit invalid buffer.increment >= buffer.size must fail before FormatMode.ALWAYS deletes storage.
    Path badStreamDir = tempDir.resolve("bad-stream-buffer");
    Path badStreamMarker = writeMarker(badStreamDir, "keep-stream");
    OzoneConfiguration badStreamSeed = new OzoneConfiguration();
    badStreamSeed.set(LocalOzoneCluster.CLIENT_STREAM_BUFFER_SIZE_KEY, "256KB", "test-ozone-site.xml");
    badStreamSeed.set(LocalOzoneCluster.CLIENT_STREAM_BUFFER_INCREMENT_KEY, "256KB", "test-ozone-site.xml");
    LocalOzoneClusterConfig badStreamConfig = LocalOzoneClusterConfig.builder(badStreamDir)
        .setFormatMode(LocalOzoneClusterConfig.FormatMode.ALWAYS)
        .build();
    IOException badStreamErr = assertPrepareFails(badStreamConfig, badStreamSeed);
    assertMessageContains(badStreamErr, LocalOzoneCluster.CLIENT_STREAM_BUFFER_INCREMENT_KEY);
    assertTrue(Files.exists(badStreamMarker));
  }

  @Test
  void prepareConfigurationKeepsServiceHttpServersEnabledWhenReconIsEnabled() throws Exception {
    Path dataDir = tempDir.resolve("recon-http-enabled");
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(dataDir)
        .setReconEnabled(true)
        .build();

    LocalOzoneCluster.PreparedConfiguration prepared = prepare(config);
    OzoneConfiguration conf = prepared.getConfiguration();

    assertTrue(conf.getBoolean(OZONE_SCM_HTTP_ENABLED_KEY, false));
    assertTrue(conf.getBoolean(OZONE_OM_HTTP_ENABLED_KEY, false));
    assertTrue(conf.getBoolean(HDDS_DATANODE_HTTP_ENABLED_KEY, false));
    assertTrue(prepared.getDatanodeConfigurations().get(0).getBoolean(HDDS_DATANODE_HTTP_ENABLED_KEY, false));
  }

  @Test
  void missingReconClassFailsClearlyBeforeFormattingStorage() throws Exception {
    ClassLoader reconHidingLoader = new ClassLoader(LocalReconController.class.getClassLoader()) {
      @Override
      protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
        if (LocalReconController.RECON_SERVER_CLASS_NAME.equals(name)) {
          throw new ClassNotFoundException(name);
        }
        return super.loadClass(name, resolve);
      }
    };

    IOException loaderErr = assertThrows(IOException.class,
        () -> LocalReconController.createIfAvailable(reconHidingLoader));
    assertMessageContains(loaderErr, "Recon is not included in this distribution");

    Path dataDir = tempDir.resolve("recon-missing-always");
    Path marker = writeMarker(dataDir, "preserve-me");
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(dataDir)
        .setReconEnabled(true)
        .setFormatMode(LocalOzoneClusterConfig.FormatMode.ALWAYS)
        .build();
    try (LocalOzoneCluster cluster = new LocalOzoneCluster(config, new OzoneConfiguration(),
        () -> LocalReconController.createIfAvailable(reconHidingLoader))) {
      IOException err = assertThrows(IOException.class, cluster::prepareConfiguration);
      assertMessageContains(err, "Recon is not included in this distribution");
    }
    assertTrue(Files.exists(marker), "FormatMode.ALWAYS must not wipe data dir when Recon is unavailable");
  }

  @ParameterizedTest
  @ValueSource(strings = {
      OZONE_SCM_HTTP_ENABLED_KEY,
      OZONE_OM_HTTP_ENABLED_KEY,
      HDDS_DATANODE_HTTP_ENABLED_KEY
  })
  void prepareConfigurationRejectsDisabledServiceHttpWhenReconIsEnabledBeforeFormat(String key) throws Exception {
    Path dataDir = tempDir.resolve("recon-http-conflict-" + key);
    Path marker = writeMarker(dataDir, "keep me");
    OzoneConfiguration seed = new OzoneConfiguration();
    seed.set(key, "false", "test-ozone-site.xml");
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(dataDir)
        .setReconEnabled(true)
        .setFormatMode(LocalOzoneClusterConfig.FormatMode.ALWAYS)
        .build();

    IOException error = assertPrepareFails(config, seed);

    assertMessageContains(error, key);
    assertMessageContains(error, "test-ozone-site.xml");
    assertTrue(Files.exists(marker),
        "format ALWAYS must not delete existing data when Recon requires service HTTP");
  }

  @Test
  void prepareConfigurationKeepsOmGrpcEnabledForGrpcTransport() throws Exception {
    OzoneConfiguration seed = new OzoneConfiguration();
    seed.set(OZONE_OM_TRANSPORT_CLASS,
        "org.apache.hadoop.ozone.om.protocolPB.GrpcOmTransportFactory", "test-ozone-site.xml");

    assertTrue(prepared(seed).getBoolean(OZONE_OM_S3_GPRC_SERVER_ENABLED, false));
  }

  @Test
  void prepareConfigurationBindsListenersToLoopbackByDefault() throws Exception {
    LocalOzoneCluster.PreparedConfiguration prepared = prepare(defaultConfig());
    OzoneConfiguration conf = prepared.getConfiguration();

    assertEquals("127.0.0.1", conf.get(OZONE_SCM_CLIENT_BIND_HOST_KEY));
    assertEquals("127.0.0.1", conf.get(OZONE_OM_HTTP_BIND_HOST_KEY));
    assertEquals("127.0.0.1", conf.get(OZONE_S3G_HTTP_BIND_HOST_KEY));
    assertEquals("127.0.0.1", prepared.getDatanodeConfigurations().get(0).get(HDDS_DATANODE_CLIENT_BIND_HOST_KEY));
  }

  @Test
  void prepareConfigurationPersistsDynamicPortsAcrossInstances()
      throws Exception {
    Path dataDir = tempDir.resolve("local-ozone");
    LocalOzoneClusterConfig config =
        LocalOzoneClusterConfig.builder(dataDir).build();

    LocalOzoneCluster.PreparedConfiguration first = prepare(config);
    LocalOzoneCluster.PreparedConfiguration second = prepare(config);

    assertTrue(first.getScmPort() > 0);
    assertTrue(first.getOmPort() > 0);
    assertEquals(first.getScmPort(), second.getScmPort());
    assertEquals(first.getOmPort(), second.getOmPort());
  }

  @Test
  void prepareConfigurationIsIdempotent() throws Exception {
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(
        tempDir.resolve("local-ozone")).build();

    try (LocalOzoneCluster cluster = newCluster(config)) {
      LocalOzoneCluster.PreparedConfiguration first =
          cluster.prepareConfiguration();
      LocalOzoneCluster.PreparedConfiguration second =
          cluster.prepareConfiguration();

      assertSame(first, second);
      assertEquals(first.getScmPort(), second.getScmPort());
      assertEquals(first.getOmPort(), second.getOmPort());
    }
  }

  @Test
  void prepareConfigurationRejectsDuplicateConfiguredPorts() {
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(
            tempDir.resolve("local-ozone"))
        .setScmPort(9860)
        .setOmPort(9860)
        .build();

    IOException error = assertPrepareFails(config);

    assertMessageContains(error, "more than once");
  }

  @Test
  void formatIfNeededPreservesExistingState() throws Exception {
    Path dataDir = tempDir.resolve("local-ozone");
    Path marker = writeMarker(dataDir, "existing");
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(dataDir)
        .setFormatMode(LocalOzoneClusterConfig.FormatMode.IF_NEEDED)
        .build();

    prepare(config);

    assertTrue(Files.exists(marker));
    assertTrue(Files.isDirectory(metadataDir(dataDir)));
  }

  @Test
  void formatAlwaysClearsExistingState() throws Exception {
    Path dataDir = tempDir.resolve("local-ozone");
    Path marker = writeMarker(dataDir, "stale");
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(dataDir)
        .setFormatMode(LocalOzoneClusterConfig.FormatMode.ALWAYS)
        .build();

    prepare(config);

    assertFalse(Files.exists(marker));
    assertTrue(Files.isDirectory(metadataDir(dataDir)));
  }

  @Test
  void formatNeverAcceptsExistingLayout() throws Exception {
    Path dataDir = tempDir.resolve("local-ozone");
    LocalOzoneClusterConfig initial =
        LocalOzoneClusterConfig.builder(dataDir).build();
    LocalOzoneCluster.PreparedConfiguration initialConfiguration =
        prepare(initial);
    LocalOzoneClusterConfig never = LocalOzoneClusterConfig.builder(dataDir)
        .setFormatMode(LocalOzoneClusterConfig.FormatMode.NEVER)
        .build();

    LocalOzoneCluster.PreparedConfiguration prepared = prepare(never);

    assertEquals(initialConfiguration.getScmPort(), prepared.getScmPort());
    assertEquals(initialConfiguration.getOmPort(), prepared.getOmPort());
  }

  @Test
  void formatNeverRejectsMissingLayout() {
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(
            tempDir.resolve("missing-local-ozone"))
        .setFormatMode(LocalOzoneClusterConfig.FormatMode.NEVER)
        .build();

    IOException error = assertPrepareFails(config);

    assertMessageContains(error, "does not exist");
  }

  @Test
  void formatNeverRejectsInvalidLayout() throws Exception {
    Path dataDir = tempDir.resolve("local-ozone");
    Files.createDirectories(dataDir);
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(dataDir)
        .setFormatMode(LocalOzoneClusterConfig.FormatMode.NEVER)
        .build();

    IOException error = assertPrepareFails(config);

    assertMessageContains(error, METADATA_DIR_NAME);
  }

  @Test
  void formatNeverRejectsMissingPortState() throws Exception {
    Path dataDir = tempDir.resolve("local-ozone");
    Files.createDirectories(metadataDir(dataDir));
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(dataDir)
        .setFormatMode(LocalOzoneClusterConfig.FormatMode.NEVER)
        .build();

    IOException error = assertPrepareFails(config);

    assertMessageContains(error, PORTS_STATE_FILE_NAME);
  }

  @Test
  void closeDeletesEphemeralDataDir() throws Exception {
    Path dataDir = tempDir.resolve("ephemeral-local-ozone");
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(dataDir)
        .setEphemeral(true)
        .build();

    try (LocalOzoneCluster cluster = newCluster(config)) {
      cluster.prepareConfiguration();
      writeMarker(dataDir, "ephemeral");
    }

    assertFalse(Files.exists(dataDir));
  }

  @Test
  void concurrentClusterOnSameDataDirIsRejected() throws Exception {
    Path dataDir = tempDir.resolve("locked-local-ozone");
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(dataDir).build();

    try (LocalOzoneCluster first = newCluster(config)) {
      first.prepareConfiguration();
      Path marker = writeMarker(dataDir, "active");

      IOException error = assertPrepareFails(config);

      assertMessageContains(error, "already in use");
      assertTrue(Files.exists(marker));
    }
  }

  @Test
  void formatAlwaysOnLockedDataDirDoesNotDeleteExistingState() throws Exception {
    Path dataDir = tempDir.resolve("locked-format-always");
    LocalOzoneClusterConfig owner = LocalOzoneClusterConfig.builder(dataDir).build();
    LocalOzoneClusterConfig challenger = LocalOzoneClusterConfig.builder(dataDir)
        .setFormatMode(LocalOzoneClusterConfig.FormatMode.ALWAYS)
        .build();

    try (LocalOzoneCluster first = newCluster(owner)) {
      first.prepareConfiguration();
      Path marker = writeMarker(dataDir, "keep me");

      IOException error = assertPrepareFails(challenger);

      assertMessageContains(error, "already in use");
      assertTrue(Files.exists(marker));
    }
  }

  @Test
  void ephemeralFailureOnLockedDataDirDoesNotDeleteDataDir() throws Exception {
    Path dataDir = tempDir.resolve("locked-ephemeral");
    LocalOzoneClusterConfig owner = LocalOzoneClusterConfig.builder(dataDir).build();
    LocalOzoneClusterConfig challenger = LocalOzoneClusterConfig.builder(dataDir)
        .setEphemeral(true)
        .build();

    try (LocalOzoneCluster first = newCluster(owner)) {
      first.prepareConfiguration();
      Path marker = writeMarker(dataDir, "keep me");

      IOException error = assertPrepareFails(challenger);

      assertMessageContains(error, "already in use");
      assertTrue(Files.exists(dataDir));
      assertTrue(Files.exists(marker));
    }
  }

  @Test
  void lockIsReleasedOnCloseAllowingSubsequentPrepare() throws Exception {
    Path dataDir = tempDir.resolve("reusable-lock");
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(dataDir).build();

    LocalOzoneCluster.PreparedConfiguration first = prepare(config);
    LocalOzoneCluster.PreparedConfiguration second = prepare(config);

    assertEquals(first.getScmPort(), second.getScmPort());
  }

  @Test
  void formatAlwaysClearsContentsWhenDataDirIsSymlink() throws Exception {
    Path targetDir = tempDir.resolve("symlink-target");
    Path marker = writeMarker(targetDir, "stale");
    Path symlinkDir = Files.createSymbolicLink(tempDir.resolve("symlink-data-dir"), targetDir);
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(symlinkDir)
        .setFormatMode(LocalOzoneClusterConfig.FormatMode.ALWAYS)
        .build();

    prepare(config);

    assertTrue(Files.isSymbolicLink(symlinkDir));
    assertFalse(Files.exists(marker), "format ALWAYS must clear files inside a symlinked dataDir");
    assertTrue(Files.isDirectory(metadataDir(symlinkDir)));
  }

  @Test
  void crossProcessLockReportsOwnerPidAndSurvivesSameJvmContender() throws Exception {
    Path dataDir = tempDir.resolve("cross-process-lock");
    Files.createDirectories(dataDir);
    Path lockFile = dataDir.resolve(LocalOzoneCluster.LOCK_FILE_NAME);
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(dataDir).build();

    // 1. Child JVM holds OS FileLock -> parent sees cross-process tryLock() == null and child PID.
    Process holder = startLockSubprocess("hold", lockFile);
    try {
      try (BufferedReader reader = new BufferedReader(new InputStreamReader(holder.getInputStream(), UTF_8))) {
        assertEquals("LOCKED", reader.readLine());
      }
      IOException error = assertPrepareFails(config);
      assertMessageContains(error, "already in use");
      assertMessageContains(error, "PID " + holder.pid());
    } finally {
      holder.destroyForcibly();
      holder.waitFor(10, TimeUnit.SECONDS);
    }

    // 2. Parent holds lock, same-JVM contender fails without opening/closing FD -> child JVM still sees lock held.
    try (LocalOzoneCluster owner = newCluster(config)) {
      owner.prepareConfiguration();
      assertPrepareFails(config);

      Process probe = startLockSubprocess("probe", lockFile);
      assertTrue(probe.waitFor(10, TimeUnit.SECONDS));
      assertEquals(2, probe.exitValue(), "same-JVM contention must not release the OS lock for other JVMs");
    }
  }

  private static Process startLockSubprocess(String mode, Path lockFile) throws IOException {
    String javaBin = Paths.get(System.getProperty("java.home"), "bin", "java").toString();
    String classpath = System.getProperty("java.class.path");
    return new ProcessBuilder(javaBin, "-cp", classpath, LockHelperMain.class.getName(), mode, lockFile.toString())
        .redirectErrorStream(true)
        .start();
  }

  /** Helper main class for cross-process FileLock tests. */
  public static final class LockHelperMain {
    private LockHelperMain() {
    }

    public static void main(String[] args) throws Exception {
      String mode = args[0];
      Path lockPath = Paths.get(args[1]);
      try (FileChannel channel = FileChannel.open(lockPath,
          StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE)) {
        FileLock lock = channel.tryLock();
        if (lock == null) {
          System.exit(2);
        }
        if ("probe".equals(mode)) {
          lock.release();
          System.exit(0);
        }
        channel.truncate(0);
        channel.write(ByteBuffer.wrap((ProcessHandle.current().pid() + "\n").getBytes(UTF_8)));
        channel.force(true);
        System.out.println("LOCKED");
        System.out.flush();
        Thread.sleep(TimeUnit.SECONDS.toMillis(30));
      }
    }
  }

  @Test
  void prepareConfigurationRejectsRegularFileDataDir() throws Exception {
    Path dataDir = tempDir.resolve("not-a-directory");
    Files.write(dataDir, "file".getBytes(UTF_8));
    LocalOzoneClusterConfig config =
        LocalOzoneClusterConfig.builder(dataDir).build();

    IOException error = assertPrepareFails(config);

    assertMessageContains(error, "not a directory");
    assertTrue(Files.isRegularFile(dataDir));
  }

  @Test
  void prepareConfigurationRejectsCorruptPortsFile() throws Exception {
    Path dataDir = tempDir.resolve("local-ozone");
    Files.createDirectories(metadataDir(dataDir));
    Files.write(portStateFile(dataDir), "scm.client=not-a-port\n".getBytes(UTF_8));
    LocalOzoneClusterConfig config =
        LocalOzoneClusterConfig.builder(dataDir).build();

    IOException error = assertPrepareFails(config);

    assertMessageContains(error, "Invalid port value");
  }

  @Test
  void persistedPortFileContainsDistinctAllocatedPorts() throws Exception {
    Path dataDir = tempDir.resolve("local-ozone");
    LocalOzoneClusterConfig config =
        LocalOzoneClusterConfig.builder(dataDir).build();

    LocalOzoneCluster.PreparedConfiguration prepared = prepare(config);

    Properties properties = loadPortState(dataDir);
    assertPositivePort(properties, "scm.client");
    assertPositivePort(properties, "scm.block");
    assertPositivePort(properties, "scm.datanode");
    assertPositivePort(properties, "scm.security");
    assertPositivePort(properties, "scm.http");
    assertPositivePort(properties, "scm.https");
    assertPositivePort(properties, "scm.ratis");
    assertPositivePort(properties, "scm.grpc");
    assertPositivePort(properties, "om.rpc");
    assertPositivePort(properties, "om.http");
    assertPositivePort(properties, "om.ratis");
    assertPositivePort(properties, "om.grpc");
    assertEquals(properties.getProperty("om.grpc"), prepared.getConfiguration().get(OZONE_OM_GRPC_PORT_KEY));
    assertPositivePort(properties, "s3g.http");
    assertPositivePort(properties, "s3g.web.http");
    assertNotEquals(properties.getProperty("scm.client"),
        properties.getProperty("om.rpc"));
  }

  @Test
  void freshPortSkipsPersistedPorts() throws Exception {
    Iterator<Integer> freePorts = Arrays.asList(40000, 40001).iterator();
    LocalOzoneCluster.PortAllocator allocator =
        new LocalOzoneCluster.PortAllocator(Collections.singleton(40000), freePorts::next);

    assertEquals(40001, allocator.reserve(0));
    assertEquals(40000, allocator.reserve(40000));
  }

  @Test
  void isPortBindableRejectsOccupiedLoopbackPort() throws Exception {
    InetAddress loopbackV4 = InetAddress.getByAddress(new byte[] {127, 0, 0, 1});
    InetAddress wildcardV4 = InetAddress.getByAddress(new byte[] {0, 0, 0, 0});
    try (ServerSocket occupied = new ServerSocket()) {
      occupied.bind(new InetSocketAddress(loopbackV4, 0));
      int port = occupied.getLocalPort();
      assertFalse(LocalOzoneCluster.PortAllocator.isPortBindable(port, loopbackV4, wildcardV4),
          "Occupied loopback port " + port + " must not be reported as bindable");
    }
  }

  @Test
  void dynamicPortsStayDistinctFromExplicitPorts() throws Exception {
    Set<Integer> excluded = new HashSet<>();
    for (int p = LocalOzoneCluster.PortAllocator.DYNAMIC_PORT_MIN;
        p < LocalOzoneCluster.PortAllocator.DYNAMIC_PORT_MAX; p++) {
      excluded.add(p);
    }
    // Excluding the entire non-ephemeral range must cleanly fall through to ephemeral fallback without looping.
    LocalOzoneCluster.PortAllocator fallbackAllocator = new LocalOzoneCluster.PortAllocator(excluded);
    int fallbackPort = fallbackAllocator.reserve(0);
    assertFalse(excluded.contains(fallbackPort), "Fallback must skip excluded range: " + fallbackPort);

    // Explicit client ports in config must be excluded from earlier dynamic reservations during prepareConfiguration().
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(tempDir.resolve("explicit-ports"))
        .setScmPort(24_100)
        .setOmPort(24_101)
        .setS3gPort(24_102)
        .setReconEnabled(true)
        .setReconPort(24_103)
        .build();
    try (LocalOzoneCluster cluster = newCluster(config)) {
      LocalOzoneCluster.PreparedConfiguration prepared = cluster.prepareConfiguration();
      assertEquals(24_100, prepared.getScmPort());
      assertEquals(24_101, prepared.getOmPort());
      assertEquals(24_102, prepared.getS3gPort());
      assertEquals(24_103, prepared.getReconPort());
    }
  }

  @ParameterizedTest
  @ValueSource(longs = {13L, 14L, 15L})
  void portAllocatorPropertyFuzzNeverCollides(long seed) throws Exception {
    SplittableRandom rng = new SplittableRandom(seed);
    for (int trial = 0; trial < 200; trial++) {
      int explicitCount = rng.nextInt(1, 5);
      Set<Integer> excluded = new HashSet<>();
      int[] explicitPorts = new int[explicitCount];
      for (int i = 0; i < explicitCount; i++) {
        int port;
        do {
          port = 20_000 + rng.nextInt(500);
        } while (!excluded.add(port));
        explicitPorts[i] = port;
      }
      int dynamicCount = rng.nextInt(5, 25);
      AtomicInteger cursor = new AtomicInteger(20_000);
      LocalOzoneCluster.PortAllocator allocator =
          new LocalOzoneCluster.PortAllocator(excluded, () -> cursor.getAndIncrement());

      Set<Integer> seen = new HashSet<>();
      for (int i = 0; i < dynamicCount; i++) {
        int p = allocator.reserve(0);
        assertFalse(excluded.contains(p), "seed=" + seed + " trial=" + trial + " picked excluded port " + p);
        assertTrue(seen.add(p), "seed=" + seed + " trial=" + trial + " duplicate dynamic port " + p);
      }
      for (int explicit : explicitPorts) {
        int p = allocator.reserve(explicit);
        assertEquals(explicit, p, "seed=" + seed + " trial=" + trial);
        assertTrue(seen.add(p), "seed=" + seed + " trial=" + trial + " explicit collided with dynamic " + p);
      }
      int dup = explicitPorts[0];
      assertThrows(IOException.class, () -> allocator.reserve(dup),
          "seed=" + seed + " trial=" + trial + " duplicate explicit port must fail");
    }
  }

  @ParameterizedTest
  @ValueSource(longs = {13L, 14L, 15L})
  void diskSpaceValidationPropertyFuzzHandlesBoundaryAndOverflow(long seed) throws Exception {
    SplittableRandom rng = new SplittableRandom(seed);
    Path dir = tempDir.resolve("fuzz-space-" + seed);
    for (int trial = 0; trial < 300; trial++) {
      long containerMiB = 1L << rng.nextInt(0, 12); // 1 MiB .. 2 GiB
      long minFreeMiB = rng.nextBoolean() ? 0L : (1L << rng.nextInt(0, 11));
      OzoneConfiguration conf = new OzoneConfiguration();
      conf.set(OZONE_SCM_CONTAINER_SIZE, containerMiB + "MB");
      conf.set(HDDS_DATANODE_VOLUME_MIN_FREE_SPACE, minFreeMiB + "MB");
      conf.set(HDDS_DATANODE_VOLUME_MIN_FREE_SPACE_PERCENT, "0");
      conf.set(HDDS_DATANODE_VOLUME_MIN_FREE_SPACE_HARD_LIMIT_PERCENT, "0");

      long required = (containerMiB + minFreeMiB) * 1024L * 1024L;
      long totalSpace = rng.nextBoolean() ? Long.MAX_VALUE : Math.max(1L, required + 1024L * 1024L * 1024L);
      long delta = rng.nextInt(-2, 3); // test -2, -1, 0, +1, +2 bytes around exact threshold
      long usableSpace = Math.max(0L, required + delta);
      boolean initialized = rng.nextBoolean();

      if (usableSpace <= required && !initialized) {
        assertThrows(IOException.class,
            () -> LocalOzoneCluster.validateAvailableDiskSpace(dir, conf, totalSpace, usableSpace, false),
            "seed=" + seed + " trial=" + trial + " usable=" + usableSpace + " req=" + required);
      } else {
        LocalOzoneCluster.validateAvailableDiskSpace(dir, conf, totalSpace, usableSpace, initialized);
      }
    }
    // Exercise saturating addition on Long.MAX_VALUE and non-zero percentage reserves.
    OzoneConfiguration overflowConf = new OzoneConfiguration();
    overflowConf.set(OZONE_SCM_CONTAINER_SIZE, "1GB");
    overflowConf.set(HDDS_DATANODE_VOLUME_MIN_FREE_SPACE, "512MB");
    overflowConf.set(HDDS_DATANODE_VOLUME_MIN_FREE_SPACE_PERCENT, "0.5");
    overflowConf.set(HDDS_DATANODE_VOLUME_MIN_FREE_SPACE_HARD_LIMIT_PERCENT, "0.2");
    assertThrows(IOException.class,
        () -> LocalOzoneCluster.validateAvailableDiskSpace(dir, overflowConf, Long.MAX_VALUE, 1024L * 1024L, false));
  }

  @ParameterizedTest
  @ValueSource(longs = {13L, 14L, 15L})
  void startupBudgetPropertyFuzzNeverOverflowsOrGoesNegative(long seed) throws Exception {
    SplittableRandom rng = new SplittableRandom(seed);
    long now = System.nanoTime();
    for (int trial = 0; trial < 150; trial++) {
      Duration total;
      int kind = rng.nextInt(5);
      if (kind == 0) {
        total = Duration.ofDays(1_000_000L + rng.nextInt(1_000_000));
      } else if (kind == 1) {
        total = Duration.ZERO;
      } else if (kind == 2) {
        total = Duration.ofMillis(rng.nextInt(1, 5000));
      } else if (kind == 3) {
        total = Duration.ofNanos(rng.nextLong(1L, 1_000_000_000L));
      } else {
        total = Duration.ofSeconds(rng.nextLong(1L, 3600L));
      }
      long startOffset = rng.nextLong(-1_000_000L, 1_000_000_000L);
      Duration remaining = LocalOzoneCluster.remainingTimeout(now - startOffset, total);
      assertFalse(remaining.isNegative(), "seed=" + seed + " trial=" + trial + " remaining=" + remaining);
      assertTrue(remaining.compareTo(total) <= 0, "seed=" + seed + " trial=" + trial);
    }
    // Huge duration must not overflow waitForReadiness when already ready.
    LocalOzoneCluster.waitForReadiness(() -> null, "fuzz-cluster", Duration.ofDays(100_000_000L));
  }

  /**
   * configureRecon() runs after configureLocalDefaults(), so the value has to be rejected where it is applied
   * rather than by a check that only covers the keys set earlier.
   */
  @Test
  void reconOverrideRejectsConflictingUserValue() {
    OzoneConfiguration seed = new OzoneConfiguration();
    seed.set(OZONE_RECON_TASK_SAFEMODE_WAIT_THRESHOLD, "9m", "test-ozone-site.xml");
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(
            tempDir.resolve("local-ozone"))
        .setReconEnabled(true)
        .build();

    IOException error = assertPrepareFails(config, seed);

    String message = error.getMessage();
    assertTrue(message.contains(OZONE_RECON_TASK_SAFEMODE_WAIT_THRESHOLD), message);
    assertTrue(message.contains("9m"), message);
  }

  @Test
  void reconOverrideAcceptsEquivalentDurationSpelling() throws Exception {
    OzoneConfiguration seed = new OzoneConfiguration();
    seed.set(OZONE_RECON_TASK_SAFEMODE_WAIT_THRESHOLD, "10000ms", "test-ozone-site.xml");
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(
            tempDir.resolve("local-ozone"))
        .setReconEnabled(true)
        .build();

    try (LocalOzoneCluster cluster = new LocalOzoneCluster(config, seed)) {
      assertEquals("10s", cluster.prepareConfiguration().getConfiguration()
          .get(OZONE_RECON_TASK_SAFEMODE_WAIT_THRESHOLD));
    }
  }

  /**
   * Regression guard: the Recon default ships in ozone-recon-default.xml, so counting only
   * ozone-default.xml as shipped would reject every run with Recon enabled.
   */
  @Test
  void reconDefaultFromModuleXmlIsNotTreatedAsUserConfig() throws Exception {
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(
            tempDir.resolve("local-ozone"))
        .setReconEnabled(true)
        .build();

    try (LocalOzoneCluster cluster = new LocalOzoneCluster(config,
        new OzoneConfiguration())) {
      assertEquals("10s", cluster.prepareConfiguration().getConfiguration()
          .get(OZONE_RECON_TASK_SAFEMODE_WAIT_THRESHOLD));
    }
  }

  @Test
  void prepareConfigurationReservesReconPortsWhenEnabled() throws Exception {
    Path dataDir = tempDir.resolve("local-ozone");
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(dataDir)
        .setReconEnabled(true)
        .setReconPort(9888)
        .build();

    try (LocalOzoneCluster cluster = newCluster(config)) {
      LocalOzoneCluster.PreparedConfiguration prepared =
          cluster.prepareConfiguration();
      OzoneConfiguration conf = prepared.getConfiguration();

      assertEquals(9888, prepared.getReconPort());
      assertEquals(9888, cluster.getReconPort());
      assertEquals("http://127.0.0.1:9888", cluster.getReconEndpoint());
      assertTrue(conf.get(OZONE_RECON_HTTP_ADDRESS_KEY).endsWith(":9888"));
      assertTrue(Files.isDirectory(dataDir.resolve("recon")));
    }
    Properties properties = loadPortState(dataDir);
    assertPositivePort(properties, "recon.http");
    assertPositivePort(properties, "recon.https");
    assertPositivePort(properties, "recon.datanode");
  }

  @Test
  void prepareConfigurationBracketsIpv6Host() throws Exception {
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(tempDir.resolve("local-ozone"))
        .setHost("::1")
        .setScmPort(9860)
        .setOmPort(9862)
        .setReconEnabled(true)
        .setReconPort(9888)
        .build();

    try (LocalOzoneCluster cluster = newCluster(config)) {
      OzoneConfiguration conf = cluster.prepareConfiguration().getConfiguration();

      assertEquals("[::1]:9860", conf.get(OZONE_SCM_CLIENT_ADDRESS_KEY));
      assertEquals("[::1]:9862", conf.get(OZONE_OM_ADDRESS_KEY));
      assertEquals("http://[::1]:9888", cluster.getReconEndpoint());
    }
  }

  @Test
  void prepareConfigurationSkipsReconWhenDisabled() throws Exception {
    Path dataDir = tempDir.resolve("local-ozone");
    LocalOzoneClusterConfig config =
        LocalOzoneClusterConfig.builder(dataDir).build();

    try (LocalOzoneCluster cluster = newCluster(config)) {
      LocalOzoneCluster.PreparedConfiguration prepared =
          cluster.prepareConfiguration();

      assertEquals(-1, prepared.getReconPort());
      assertEquals(-1, cluster.getReconPort());
      assertEquals("", cluster.getReconEndpoint());
    }
    assertFalse(loadPortState(dataDir).stringPropertyNames().stream()
        .anyMatch(key -> key.startsWith("recon.")));
  }

  @Test
  void prepareConfigurationRejectsDisabledReconHttpListener() {
    OzoneConfiguration seed = new OzoneConfiguration();
    seed.setBoolean(OZONE_RECON_HTTP_ENABLED_KEY, false);
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(tempDir.resolve("local-ozone"))
        .setReconEnabled(true)
        .build();

    IOException error = assertPrepareFails(config, seed);

    assertMessageContains(error, OZONE_RECON_HTTP_ENABLED_KEY);
  }

  @ParameterizedTest
  @EnumSource(HttpConfig.Policy.class)
  void prepareConfigurationChecksHttpPolicyForRecon(HttpConfig.Policy policy) throws Exception {
    OzoneConfiguration seed = new OzoneConfiguration();
    seed.set(OZONE_HTTP_POLICY_KEY, policy.name(), "test-ozone-site.xml");
    LocalOzoneClusterConfig reconOnly = LocalOzoneClusterConfig.builder(tempDir.resolve("local-ozone"))
        .setS3gEnabled(false)
        .setReconEnabled(true)
        .build();

    if (policy.isHttpEnabled()) {
      try (LocalOzoneCluster cluster = new LocalOzoneCluster(reconOnly, seed)) {
        cluster.prepareConfiguration();
      }
    } else {
      IOException error = assertPrepareFails(reconOnly, seed);
      assertMessageContains(error, OZONE_HTTP_POLICY_KEY);
      assertMessageContains(error, "test-ozone-site.xml");
    }
  }

  @Test
  void formatNeverRejectsPortStateMissingReconPorts() throws Exception {
    Path dataDir = tempDir.resolve("local-ozone");
    prepare(LocalOzoneClusterConfig.builder(dataDir).build());
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(dataDir)
        .setFormatMode(LocalOzoneClusterConfig.FormatMode.NEVER)
        .setReconEnabled(true)
        .build();

    IOException error = assertPrepareFails(config);

    assertMessageContains(error, "recon.");
  }

  @Test
  void formatNeverRejectsPortStateMissingS3GatewayPorts() throws Exception {
    Path dataDir = tempDir.resolve("local-ozone");
    prepare(LocalOzoneClusterConfig.builder(dataDir).setS3gEnabled(false).build());
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(dataDir)
        .setFormatMode(LocalOzoneClusterConfig.FormatMode.NEVER)
        .build();

    IOException error = assertPrepareFails(config);

    assertMessageContains(error, "s3g.");
  }

  @Test
  void prepareConfigurationCreatesDatanodeConfigurations() throws Exception {
    Path dataDir = tempDir.resolve("local-ozone");
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(dataDir)
        .setDatanodes(2)
        .build();

    LocalOzoneCluster.PreparedConfiguration prepared = prepare(config);

    assertEquals(2, prepared.getDatanodeConfigurations().size());
    for (int index = 0; index < 2; index++) {
      OzoneConfiguration dnConf = prepared.getDatanodeConfigurations().get(index);
      Path datanodeDir = dataDir.resolve("datanode-" + index);
      assertTrue(Files.isDirectory(datanodeDir.resolve("ozone-metadata")));
      assertTrue(Files.isDirectory(datanodeDir.resolve("data")));
      assertEquals(datanodeDir.resolve("ozone-metadata").toString(),
          dnConf.get(OZONE_METADATA_DIRS));
      assertEquals(datanodeDir.resolve("data").toString(),
          dnConf.get(HDDS_DATANODE_DIR_KEY));
      assertTrue(dnConf.getInt(HDDS_CONTAINER_IPC_PORT, 0) > 0);
    }
    assertNotEquals(
        prepared.getDatanodeConfigurations().get(0)
            .getInt(HDDS_CONTAINER_IPC_PORT, 0),
        prepared.getDatanodeConfigurations().get(1)
            .getInt(HDDS_CONTAINER_IPC_PORT, 0));
  }

  @Test
  void prepareConfigurationRejectsTooManyDatanodes() throws Exception {
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(
            tempDir.resolve("local-ozone"))
        .setDatanodes(LocalOzoneCluster.MAX_DATANODES + 1)
        .build();

    IOException error = assertPrepareFails(config);

    assertEquals("Datanode count " + (LocalOzoneCluster.MAX_DATANODES + 1)
        + " exceeds the local maximum of " + LocalOzoneCluster.MAX_DATANODES
        + "; each datanode reserves 8 local ports.", error.getMessage());
  }

  @Test
  void zeroDatanodesIsRejected() throws Exception {
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(
            tempDir.resolve("local-ozone"))
        .setDatanodes(0)
        .build();

    IOException error = assertPrepareFails(config);

    assertMessageContains(error, "Datanode count 0");
  }

  /** Configuration#unset() keeps the source, so the key must read as unconfigured, not as a conflict. */
  @Test
  void keyUnsetAfterBeingConfiguredIsNotRejected() throws Exception {
    OzoneConfiguration seed = new OzoneConfiguration();
    seed.set(OZONE_REPLICATION, ReplicationFactor.THREE.name(), "test-ozone-site.xml");
    seed.unset(OZONE_REPLICATION);

    assertEquals(ReplicationFactor.ONE.name(), prepared(seed).get(OZONE_REPLICATION));
  }

  @Test
  void configuredMetadataDirIsReplacedByTheLocalDataDir() throws Exception {
    OzoneConfiguration seed = new OzoneConfiguration();
    seed.set(OZONE_METADATA_DIRS, "/real/cluster/metadata", "test-ozone-site.xml");

    assertEquals(metadataDir(tempDir.resolve("local-ozone")).toString(),
        prepared(seed).get(OZONE_METADATA_DIRS));
  }

  @Test
  void defaultsFileNamedByPathCountsAsUserConfig() {
    OzoneConfiguration seed = new OzoneConfiguration();
    seed.set(OZONE_REPLICATION, ReplicationFactor.THREE.name(), "/home/me/ozone-default.xml");

    IOException error = assertPrepareFails(seed);

    assertMessageContains(error, OZONE_REPLICATION);
  }

  @Test
  void tooManyDatanodesIsRejectedBeforeFormatDeletesDataDir() throws Exception {
    Path dataDir = tempDir.resolve("local-ozone");
    Path marker = writeMarker(dataDir, "keep me");
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(dataDir)
        .setFormatMode(LocalOzoneClusterConfig.FormatMode.ALWAYS)
        .setDatanodes(LocalOzoneCluster.MAX_DATANODES + 1)
        .build();

    assertPrepareFails(config);

    assertTrue(Files.exists(marker),
        "format ALWAYS must not delete the data dir for a run that cannot start");
  }

  @Test
  void conflictingUserConfigIsRejected() {
    OzoneConfiguration seed = new OzoneConfiguration();
    seed.set(OZONE_REPLICATION, ReplicationFactor.THREE.name(), "test-ozone-site.xml");

    IOException error = assertPrepareFails(seed);

    assertMessageContains(error, OZONE_REPLICATION);
    assertMessageContains(error, ReplicationFactor.ONE.name());
    assertMessageContains(error, ReplicationFactor.THREE.name());
    assertMessageContains(error, "test-ozone-site.xml");
  }

  @Test
  void userConfigMatchingTheLocalRequirementIsAccepted() throws Exception {
    OzoneConfiguration seed = new OzoneConfiguration();
    seed.set(OZONE_REPLICATION, ReplicationFactor.ONE.name(), "test-ozone-site.xml");

    assertEquals(ReplicationFactor.ONE.name(), prepared(seed).get(OZONE_REPLICATION));
  }

  @Test
  void conflictingUserConfigIsRejectedBeforeFormatDeletesDataDir() throws Exception {
    Path dataDir = tempDir.resolve("local-ozone");
    Path marker = writeMarker(dataDir, "keep me");
    OzoneConfiguration seed = new OzoneConfiguration();
    seed.set(OZONE_REPLICATION, ReplicationFactor.THREE.name(), "test-ozone-site.xml");
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(dataDir)
        .setFormatMode(LocalOzoneClusterConfig.FormatMode.ALWAYS)
        .build();

    assertPrepareFails(config, seed);

    assertTrue(Files.exists(marker),
        "format ALWAYS must not delete the data dir for a run that cannot start");
  }

  @Test
  void duplicateConfiguredPortsAreRejectedBeforeFormatDeletesDataDir() throws Exception {
    Path dataDir = tempDir.resolve("local-ozone");
    Path marker = writeMarker(dataDir, "keep me");
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(dataDir)
        .setFormatMode(LocalOzoneClusterConfig.FormatMode.ALWAYS)
        .setScmPort(9860)
        .setOmPort(9860)
        .build();

    IOException error = assertPrepareFails(config);

    assertMessageContains(error, "more than once");
    assertTrue(Files.exists(marker),
        "format ALWAYS must not delete the data dir for a run that cannot start");
  }

  /** Hadoop keeps XML whitespace, so padding around the required value is not a conflict. */
  @Test
  void paddedValueMatchingTheLocalRequirementIsAccepted() throws Exception {
    OzoneConfiguration seed = new OzoneConfiguration();
    seed.set(OZONE_REPLICATION_TYPE, "\n  STAND_ALONE\n", "test-ozone-site.xml");

    assertEquals(ReplicationType.STAND_ALONE.name(), prepared(seed).get(OZONE_REPLICATION_TYPE));
  }

  /** Duration#toNanos throws ArithmeticException for this timeout, so the wait must not call it. */
  @Test
  void readinessAcceptsTimeoutBeyondNanoTimeRange() throws Exception {
    LocalOzoneCluster.waitForReadiness(() -> null, "Ozone cluster",
        Duration.ofDays(999_999_999L));
  }

  @Test
  void equivalentDurationSpellingIsAccepted() throws Exception {
    OzoneConfiguration seed = new OzoneConfiguration();
    seed.set(HDDS_HEARTBEAT_INTERVAL, "1000ms", "test-ozone-site.xml");
    seed.set(OZONE_OM_RATIS_MINIMUM_TIMEOUT_KEY, "1000ms", "test-ozone-site.xml");
    seed.set(HDDS_SCM_WAIT_TIME_AFTER_SAFE_MODE_EXIT, "3000ms", "test-ozone-site.xml");

    OzoneConfiguration conf = prepared(seed);

    assertEquals("1s", conf.get(HDDS_HEARTBEAT_INTERVAL));
    assertEquals("1s", conf.get(OZONE_OM_RATIS_MINIMUM_TIMEOUT_KEY));
    assertEquals("3s", conf.get(HDDS_SCM_WAIT_TIME_AFTER_SAFE_MODE_EXIT));
  }

  @Test
  void unitlessConfigurationDurationsAreRejected() {
    assertUnitlessDurationRejected(HDDS_HEARTBEAT_INTERVAL, "1000");
    assertUnitlessDurationRejected(OZONE_OM_RATIS_MINIMUM_TIMEOUT_KEY, "1");
    assertUnitlessDurationRejected(HDDS_SCM_WAIT_TIME_AFTER_SAFE_MODE_EXIT, "3000");
  }

  @Test
  void equivalentBooleanSpellingIsAccepted() throws Exception {
    OzoneConfiguration seed = new OzoneConfiguration();
    seed.set(HDDS_CONTAINER_RATIS_ENABLED_KEY, "FALSE", "test-ozone-site.xml");

    assertFalse(prepared(seed).getBoolean(HDDS_CONTAINER_RATIS_ENABLED_KEY, true));
  }

  @Test
  void numericReplicationIsAccepted() throws Exception {
    OzoneConfiguration seed = new OzoneConfiguration();
    seed.set(OZONE_SERVER_DEFAULT_REPLICATION_KEY, "1", "test-ozone-site.xml");

    assertEquals(ReplicationFactor.ONE.name(),
        prepared(seed).get(OZONE_SERVER_DEFAULT_REPLICATION_KEY));
  }

  @Test
  void conflictingDurationIsRejected() {
    OzoneConfiguration seed = new OzoneConfiguration();
    seed.set(HDDS_HEARTBEAT_INTERVAL, "30s", "test-ozone-site.xml");

    IOException error = assertPrepareFails(seed);

    assertMessageContains(error, HDDS_HEARTBEAT_INTERVAL);
    assertMessageContains(error, "30s");
  }

  @Test
  void unparseableValueIsRejected() {
    OzoneConfiguration seed = new OzoneConfiguration();
    seed.set(HDDS_HEARTBEAT_INTERVAL, "banana", "test-ozone-site.xml");

    IOException error = assertPrepareFails(seed);

    assertMessageContains(error, HDDS_HEARTBEAT_INTERVAL);
    assertMessageContains(error, "banana");
  }

  /**
   * Regression guard: ozone-default.xml ships hdds.heartbeat.interval=30s, so a shipped default read as a
   * user choice would reject every run.
   */
  @Test
  void shippedDefaultIsNotTreatedAsUserConfig() throws Exception {
    assertEquals("1s", prepared(new OzoneConfiguration()).get(HDDS_HEARTBEAT_INTERVAL));
    assertNotEquals("1s", new OzoneConfiguration().get(HDDS_HEARTBEAT_INTERVAL),
        "the shipped default must differ from the local value, or this guards nothing");
  }

  @Test
  void generatedShippedDefaultIsNotTreatedAsUserConfig() throws Exception {
    OzoneConfiguration seed = new OzoneConfiguration();
    seed.set(OZONE_REPLICATION, ReplicationFactor.THREE.name(), "hdds-server-scm-default.xml");

    assertEquals(ReplicationFactor.ONE.name(), prepared(seed).get(OZONE_REPLICATION));
  }

  @Test
  void safeModeRuleBlockerListsOnlyUnmetRules() {
    String blocker = LocalOzoneCluster.formatSafeModeRuleBlocker(Arrays.asList(
        safeModeRule("registered datanodes", true, "registered"),
        safeModeRule("healthy containers", false, "1 of 3 reported")));

    assertEquals("healthy containers: 1 of 3 reported", blocker);
  }

  @Test
  void safeModeRuleBlockerFallsBackToSatisfiedRuleStatuses() {
    String blocker = LocalOzoneCluster.formatSafeModeRuleBlocker(Collections.singletonList(
        safeModeRule("registered datanodes", true, "registered")));

    assertEquals("all rules currently report satisfied: registered datanodes: registered", blocker);
  }

  @Test
  void safeModeRuleBlockerExplainsUnavailableRuleStatus() {
    assertEquals("safe-mode rule status is not available yet",
        LocalOzoneCluster.formatSafeModeRuleBlocker(Collections.emptyList()));
  }

  @Test
  void readinessOnlyRequestsDetailedStatusOnTimeout() throws Exception {
    AtomicInteger detailCalls = new AtomicInteger();
    AtomicInteger pollCalls = new AtomicInteger();
    LocalOzoneCluster.waitForReadiness(includeDetails -> {
      if (includeDetails) {
        detailCalls.incrementAndGet();
      }
      return pollCalls.incrementAndGet() < 3 ? "still waiting" : null;
    }, "Ozone cluster", Duration.ofSeconds(10), Duration.ofSeconds(10));
    assertEquals(0, detailCalls.get());

    AtomicInteger timeoutDetailCalls = new AtomicInteger();
    TimeoutException timeout = assertThrows(TimeoutException.class,
        () -> LocalOzoneCluster.waitForReadiness(includeDetails -> {
          if (includeDetails) {
            timeoutDetailCalls.incrementAndGet();
            return "detailed rule blocker";
          }
          return "summary";
        }, "Ozone cluster", Duration.ZERO, Duration.ofSeconds(5)));
    assertEquals(1, timeoutDetailCalls.get());
    assertMessageContains(timeout, "detailed rule blocker");
  }

  @Test
  void rocksDbPreloadPropagatesErrorsAndEnforcesTimeout() throws Exception {
    LocalOzoneCluster.awaitRocksDbPreload(null, Duration.ZERO, Duration.ofSeconds(1));

    java.util.concurrent.FutureTask<Void> ok = LocalOzoneCluster.startRocksDbPreload(() -> { });
    LocalOzoneCluster.awaitRocksDbPreload(ok, Duration.ofSeconds(5), Duration.ofSeconds(5));

    java.util.concurrent.FutureTask<Void> linkageFailure = LocalOzoneCluster.startRocksDbPreload(() -> {
      throw new UnsatisfiedLinkError("missing rocksdb jni");
    });
    UnsatisfiedLinkError linkageError = assertThrows(UnsatisfiedLinkError.class,
        () -> LocalOzoneCluster.awaitRocksDbPreload(linkageFailure, Duration.ofSeconds(5), Duration.ofSeconds(5)));
    assertTrue(linkageError.getMessage().contains("missing rocksdb jni"), linkageError.getMessage());

    java.util.concurrent.CountDownLatch gate = new java.util.concurrent.CountDownLatch(1);
    java.util.concurrent.FutureTask<Void> slow = LocalOzoneCluster.startRocksDbPreload(() -> {
      try {
        gate.await();
      } catch (InterruptedException ignored) {
        Thread.currentThread().interrupt();
      }
    });
    try {
      IOException timeout = assertThrows(IOException.class,
          () -> LocalOzoneCluster.awaitRocksDbPreload(slow, Duration.ofMillis(20), Duration.ofSeconds(3)));
      assertMessageContains(timeout, "PT3S");
    } finally {
      gate.countDown();
    }
  }

  @Test
  void readinessTimeoutNamesTheUnmetCondition() {
    TimeoutException error = assertThrows(TimeoutException.class,
        () -> LocalOzoneCluster.waitForReadiness(() -> "only 1 of 3 datanodes have registered",
            "Ozone cluster", Duration.ZERO));

    assertMessageContains(error, "only 1 of 3 datanodes have registered");
    assertMessageContains(error, "Ozone cluster");
  }

  @Test
  void readinessReturnsOnceBlockerReportsReady() throws Exception {
    AtomicInteger attempts = new AtomicInteger();

    LocalOzoneCluster.waitForReadiness(
        () -> attempts.incrementAndGet() < 2 ? "not yet" : null, "Ozone cluster",
        Duration.ofSeconds(30));

    assertEquals(2, attempts.get());
  }

  @Test
  void persistedPortFileContainsDatanodePorts() throws Exception {
    Path dataDir = tempDir.resolve("local-ozone");
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(dataDir)
        .setDatanodes(1)
        .build();

    prepare(config);

    Properties properties = loadPortState(dataDir);
    assertPositivePort(properties, "dn.0.http");
    assertPositivePort(properties, "dn.0.client");
    assertPositivePort(properties, "dn.0.container.ipc");
    assertPositivePort(properties, "dn.0.ratis.ipc");
    assertPositivePort(properties, "dn.0.ratis.admin");
    assertPositivePort(properties, "dn.0.ratis.server");
    assertEquals(properties.getProperty("dn.0.ratis.ipc"), properties.getProperty("dn.0.ratis.admin"));
    assertEquals(properties.getProperty("dn.0.ratis.ipc"), properties.getProperty("dn.0.ratis.server"));
    assertPositivePort(properties, "dn.0.ratis.datastream");
    assertPositivePort(properties, "dn.0.replication");
  }

  @Test
  void prepareConfigurationSetsRatisBindHostsAndSharesDatanodeRatisPortAcrossRestarts() throws Exception {
    Path dataDir = tempDir.resolve("ratis-bind-and-share");
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(dataDir)
        .setBindHost("127.0.0.1")
        .setS3BindHost("0.0.0.0")
        .build();

    LocalOzoneCluster.PreparedConfiguration first = prepare(config);
    OzoneConfiguration conf = first.getConfiguration();
    OzoneConfiguration dnConf = first.getDatanodeConfigurations().get(0);

    assertEquals("127.0.0.1", conf.get(OZONE_SCM_CLIENT_BIND_HOST_KEY));
    assertEquals("127.0.0.1", conf.get(OZONE_SCM_GRPC_BIND_HOST_KEY));
    assertEquals("127.0.0.1", conf.get(OZONE_OM_HTTP_BIND_HOST_KEY));
    assertEquals("127.0.0.1", conf.get(LocalOzoneCluster.SCM_RATIS_GRPC_SERVER_HOST_KEY));
    assertEquals("127.0.0.1", conf.get(LocalOzoneCluster.OM_RATIS_GRPC_SERVER_HOST_KEY));
    assertEquals("127.0.0.1", dnConf.get(HDDS_DATANODE_CLIENT_BIND_HOST_KEY));
    assertEquals("127.0.0.1", dnConf.get(HDDS_CONTAINER_IPC_BIND_HOST_KEY));
    assertEquals("127.0.0.1", dnConf.getObject(ReplicationServer.ReplicationConfig.class).getBindHost());
    assertEquals("127.0.0.1", dnConf.get(LocalOzoneCluster.DN_RATIS_GRPC_SERVER_HOST_KEY));
    assertEquals("127.0.0.1", dnConf.get(LocalOzoneCluster.DN_RATIS_GRPC_CLIENT_HOST_KEY));
    assertEquals("127.0.0.1", dnConf.get(LocalOzoneCluster.DN_RATIS_GRPC_ADMIN_HOST_KEY));
    assertEquals("0.0.0.0", conf.get(OZONE_S3G_HTTP_BIND_HOST_KEY));

    // RatisUtil must preserve the authoritative ozone.scm.ratis.port over raft.grpc.server.port overrides.
    OzoneConfiguration scmPortOverrideConf = new OzoneConfiguration(conf);
    scmPortOverrideConf.setInt("ozone.scm.ha.raft.grpc.server.port", 65_432);
    RaftProperties scmRaftProps = RatisUtil.newRaftProperties(scmPortOverrideConf);
    assertEquals("127.0.0.1", scmRaftProps.get("raft.grpc.server.host"));
    assertEquals(Integer.toString(conf.getInt(OZONE_SCM_RATIS_PORT_KEY, 0)),
        scmRaftProps.get("raft.grpc.server.port"));

    int ratisPort = dnConf.getInt(HDDS_CONTAINER_RATIS_IPC_PORT, 0);
    assertTrue(ratisPort > 0);
    assertEquals(ratisPort, dnConf.getInt(HDDS_CONTAINER_RATIS_ADMIN_PORT, 0));
    assertEquals(ratisPort, dnConf.getInt(HDDS_CONTAINER_RATIS_SERVER_PORT, 0));

    // Warm restart reuses the shared Ratis port without hitting duplicate-port validation.
    LocalOzoneCluster.PreparedConfiguration second = prepare(config);
    OzoneConfiguration secondDnConf = second.getDatanodeConfigurations().get(0);
    assertEquals(ratisPort, secondDnConf.getInt(HDDS_CONTAINER_RATIS_IPC_PORT, 0));
    assertEquals(ratisPort, secondDnConf.getInt(HDDS_CONTAINER_RATIS_ADMIN_PORT, 0));
    assertEquals(ratisPort, secondDnConf.getInt(HDDS_CONTAINER_RATIS_SERVER_PORT, 0));

    // Legacy persisted port files with distinct Ratis ports remain supported on restart.
    Path legacyDir = tempDir.resolve("legacy-distinct-ratis-ports");
    LocalOzoneClusterConfig legacyConfig = LocalOzoneClusterConfig.builder(legacyDir).build();
    prepare(legacyConfig);
    Properties legacyProps = loadPortState(legacyDir);
    Set<Integer> usedLegacyPorts = new HashSet<>();
    for (String key : legacyProps.stringPropertyNames()) {
      usedLegacyPorts.add(Integer.parseInt(legacyProps.getProperty(key).trim()));
    }
    int ipcPort = Integer.parseInt(legacyProps.getProperty("dn.0.ratis.ipc"));
    int distinctAdminPort = nextUnusedPort(usedLegacyPorts, 29_101);
    int distinctServerPort = nextUnusedPort(usedLegacyPorts, distinctAdminPort + 1);
    legacyProps.setProperty("dn.0.ratis.admin", Integer.toString(distinctAdminPort));
    legacyProps.setProperty("dn.0.ratis.server", Integer.toString(distinctServerPort));
    try (OutputStream out = Files.newOutputStream(portStateFile(legacyDir))) {
      legacyProps.store(out, "legacy ports");
    }
    OzoneConfiguration legacyDnConf = prepare(legacyConfig).getDatanodeConfigurations().get(0);
    assertEquals(ipcPort, legacyDnConf.getInt(HDDS_CONTAINER_RATIS_IPC_PORT, 0));
    assertEquals(distinctAdminPort, legacyDnConf.getInt(HDDS_CONTAINER_RATIS_ADMIN_PORT, 0));
    assertEquals(distinctServerPort, legacyDnConf.getInt(HDDS_CONTAINER_RATIS_SERVER_PORT, 0));
  }

  private static int nextUnusedPort(Set<Integer> used, int start) {
    int candidate = start;
    while (!used.add(candidate)) {
      candidate++;
    }
    return candidate;
  }

  @Test
  void s3DisplayHostTracksSpecificS3BindHostAndNoS3gIgnoresInvalidS3BindHost() throws Exception {
    try (LocalOzoneCluster ipv6S3 = newCluster(LocalOzoneClusterConfig.builder(tempDir.resolve("s3-ipv6"))
        .setHost("127.0.0.1")
        .setS3BindHost("::1")
        .build())) {
      assertEquals("127.0.0.1", ipv6S3.getDisplayHost());
      assertEquals("::1", ipv6S3.getS3DisplayHost());
    }

    try (LocalOzoneCluster specificS3 = newCluster(LocalOzoneClusterConfig.builder(tempDir.resolve("s3-specific"))
        .setHost("127.0.0.1")
        .setS3BindHost("127.0.0.2")
        .build())) {
      assertEquals("127.0.0.2", specificS3.getS3DisplayHost());
    }

    try (LocalOzoneCluster wildcardS3 = newCluster(LocalOzoneClusterConfig.builder(tempDir.resolve("s3-wildcard"))
        .setHost("127.0.0.1")
        .setS3BindHost("0.0.0.0")
        .build())) {
      assertEquals("127.0.0.1", wildcardS3.getS3DisplayHost());
    }

    try (LocalOzoneCluster wildcardIpv6 = newCluster(LocalOzoneClusterConfig.builder(tempDir.resolve("host-ipv6-any"))
        .setHost("::")
        .build())) {
      assertEquals("::1", wildcardIpv6.getDisplayHost());
      assertEquals("::1", wildcardIpv6.getS3DisplayHost());
    }

    // With --no-s3g, an unresolvable s3BindHost must not break SCM/OM dynamic port allocation.
    LocalOzoneClusterConfig noS3gConfig = LocalOzoneClusterConfig.builder(tempDir.resolve("no-s3g-bad-s3-bind"))
        .setS3gEnabled(false)
        .setS3BindHost("nonexistent.invalid.s3.host.test")
        .build();
    LocalOzoneCluster.PreparedConfiguration prepared = prepare(noS3gConfig);
    assertTrue(prepared.getScmPort() > 0);
    assertTrue(prepared.getOmPort() > 0);
  }

  @Test
  void prepareConfigurationPersistsDatanodePortsAcrossInstances()
      throws Exception {
    Path dataDir = tempDir.resolve("local-ozone");
    LocalOzoneClusterConfig config =
        LocalOzoneClusterConfig.builder(dataDir).build();

    LocalOzoneCluster.PreparedConfiguration first = prepare(config);
    LocalOzoneCluster.PreparedConfiguration second = prepare(config);

    assertEquals(
        first.getDatanodeConfigurations().get(0)
            .getInt(HDDS_CONTAINER_IPC_PORT, 0),
        second.getDatanodeConfigurations().get(0)
            .getInt(HDDS_CONTAINER_IPC_PORT, 0));
  }

  @Test
  void formatNeverRejectsPortStateMissingDatanodePorts() throws Exception {
    Path dataDir = tempDir.resolve("local-ozone");
    prepare(LocalOzoneClusterConfig.builder(dataDir).setDatanodes(1).build());
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(dataDir)
        .setFormatMode(LocalOzoneClusterConfig.FormatMode.NEVER)
        .setDatanodes(2)
        .build();

    IOException error = assertPrepareFails(config);

    assertMessageContains(error, "dn.1.");
  }

  @Test
  void getDatanodeCountReturnsZeroBeforeStart() throws Exception {
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(
            tempDir.resolve("local-ozone"))
        .setDatanodes(3)
        .build();

    try (LocalOzoneCluster cluster = newCluster(config)) {
      cluster.prepareConfiguration();

      assertEquals(0, cluster.getDatanodeCount());
    }
  }

  @Test
  void executeWithinStartupTimeoutReturnsStartupResult() throws Exception {
    assertEquals(0, LocalOzoneCluster.executeWithinStartupTimeout("Recon", () -> 0,
        () -> { }, Duration.ofSeconds(30)));
  }

  @Test
  void asyncServiceStartCancelAndCleanupStopsAlreadyStartedService() throws Exception {
    AtomicBoolean cleanedUp = new AtomicBoolean();
    LocalOzoneCluster.AsyncServiceStart<String> started =
        LocalOzoneCluster.AsyncServiceStart.launch("S3 Gateway", () -> "ready", () -> cleanedUp.set(true));

    started.cancelAndCleanup();

    assertTrue(cleanedUp.get());
  }

  @Test
  void asyncServiceStartCancelAndCleanupInterruptsBlockedTaskAndRunsCleanup() throws Exception {
    CountDownLatch startedLatch = new CountDownLatch(1);
    CountDownLatch interruptedLatch = new CountDownLatch(1);
    AtomicBoolean cleanedUp = new AtomicBoolean();
    LocalOzoneCluster.AsyncServiceStart<Void> blocked = LocalOzoneCluster.AsyncServiceStart.launch("S3 Gateway", () -> {
      startedLatch.countDown();
      try {
        Thread.sleep(TimeUnit.MINUTES.toMillis(5));
      } catch (InterruptedException ex) {
        interruptedLatch.countDown();
        Thread.currentThread().interrupt();
      }
      return null;
    }, () -> cleanedUp.set(true));

    assertTrue(startedLatch.await(5, TimeUnit.SECONDS));
    blocked.cancelAndCleanup();

    assertTrue(interruptedLatch.await(5, TimeUnit.SECONDS));
    assertTrue(cleanedUp.get());
  }

  @Test
  void asyncServiceStartZeroTimeoutRunsCleanupAndShutsDownExecutor() throws Exception {
    AtomicBoolean cleanedUp = new AtomicBoolean();
    LocalOzoneCluster.AsyncServiceStart<String> started =
        LocalOzoneCluster.AsyncServiceStart.launch("S3 Gateway", () -> "ready", () -> cleanedUp.set(true));

    IOException error = assertThrows(IOException.class,
        () -> started.await(Duration.ZERO, Duration.ofSeconds(10)));
    assertMessageContains(error, "PT10S");
    assertTrue(cleanedUp.get(), "expired await must still run cleanup and shut down executor");
  }

  @Test
  void executeWithinStartupTimeoutFailsFastWhenStartupBlocks() throws Exception {
    CountDownLatch interrupted = new CountDownLatch(1);

    IOException error =
        assertThrows(IOException.class, () -> LocalOzoneCluster.executeWithinStartupTimeout(
            "Recon", () -> {
              try {
                Thread.sleep(TimeUnit.MINUTES.toMillis(5));
              } catch (InterruptedException e) {
                interrupted.countDown();
                Thread.currentThread().interrupt();
              }
              return 0;
            }, () -> { }, Duration.ofMillis(200)));

    assertMessageContains(error, "did not start within");
    assertTrue(interrupted.await(30, TimeUnit.SECONDS),
        "blocked startup should be interrupted on timeout");
  }

  @Test
  void executeWithinStartupTimeoutPropagatesStartupFailure() {
    AtomicBoolean cleanedUp = new AtomicBoolean();
    IOException error =
        assertThrows(IOException.class, () -> LocalOzoneCluster.executeWithinStartupTimeout(
            "Recon", () -> {
              throw new IOException("startup boom");
            }, () -> cleanedUp.set(true), Duration.ofSeconds(30)));

    assertMessageContains(error, "startup boom");
    assertTrue(cleanedUp.get(), "a failed startup should run its cleanup");
  }

  private LocalOzoneCluster.PreparedConfiguration prepare(
      LocalOzoneClusterConfig config) throws IOException {
    try (LocalOzoneCluster cluster = newCluster(config)) {
      return cluster.prepareConfiguration();
    }
  }

  private LocalOzoneCluster newCluster(LocalOzoneClusterConfig config) {
    return new LocalOzoneCluster(config, new OzoneConfiguration());
  }

  private OzoneConfiguration prepared(OzoneConfiguration seed) throws IOException {
    LocalOzoneClusterConfig config = defaultConfig();
    try (LocalOzoneCluster cluster = new LocalOzoneCluster(config, seed)) {
      return cluster.prepareConfiguration().getConfiguration();
    }
  }

  private LocalOzoneClusterConfig defaultConfig() {
    return LocalOzoneClusterConfig.builder(tempDir.resolve("local-ozone")).build();
  }

  private IOException assertPrepareFails(LocalOzoneClusterConfig config) {
    return assertPrepareFails(config, new OzoneConfiguration());
  }

  private IOException assertPrepareFails(OzoneConfiguration seed) {
    return assertPrepareFails(defaultConfig(), seed);
  }

  private IOException assertPrepareFails(LocalOzoneClusterConfig config,
      OzoneConfiguration seed) {
    return assertThrows(IOException.class, () -> {
      try (LocalOzoneCluster cluster = new LocalOzoneCluster(config, seed)) {
        cluster.prepareConfiguration();
      }
    });
  }

  private void assertUnitlessDurationRejected(String key, String value) {
    OzoneConfiguration seed = new OzoneConfiguration();
    seed.set(key, value, "test-ozone-site.xml");

    IOException error = assertPrepareFails(seed);

    assertMessageContains(error, key);
    assertMessageContains(error, value);
    assertMessageContains(error, "test-ozone-site.xml");
  }

  private void assertMessageContains(Exception error, String expectedText) {
    assertTrue(error.getMessage().contains(expectedText), error.getMessage());
  }

  private Path writeMarker(Path dataDir, String content) throws IOException {
    Files.createDirectories(dataDir);
    Path marker = dataDir.resolve("marker.txt");
    Files.write(marker, content.getBytes(UTF_8));
    return marker;
  }

  private Properties loadPortState(Path dataDir) throws IOException {
    Properties properties = new Properties();
    try (InputStream input = Files.newInputStream(portStateFile(dataDir))) {
      properties.load(input);
    }
    return properties;
  }

  private void assertPositivePort(Properties properties, String key) {
    assertTrue(Integer.parseInt(properties.getProperty(key)) > 0, key);
  }

  private static SafeModeRuleStatusProto safeModeRule(String name, boolean validated, String status) {
    return SafeModeRuleStatusProto.newBuilder()
        .setRuleName(name)
        .setValidate(validated)
        .setStatusText(status)
        .build();
  }

  private Path metadataDir(Path dataDir) {
    return dataDir.resolve(METADATA_DIR_NAME);
  }

  private Path portStateFile(Path dataDir) {
    return dataDir.resolve(PORTS_STATE_FILE_NAME);
  }
}
