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
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_SCM_BLOCK_SIZE;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_ADDRESS_KEY;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.UUID;
import org.apache.hadoop.hdds.client.ReplicationConfig;
import org.apache.hadoop.hdds.client.ReplicationFactor;
import org.apache.hadoop.hdds.client.ReplicationType;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.ozone.DataTestUtil;
import org.apache.hadoop.ozone.client.BucketArgs;
import org.apache.hadoop.ozone.client.OzoneBucket;
import org.apache.hadoop.ozone.client.OzoneClient;
import org.apache.hadoop.ozone.client.OzoneClientFactory;
import org.apache.hadoop.ozone.client.OzoneKeyDetails;
import org.apache.hadoop.ozone.client.OzoneVolume;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.util.ShutdownHookManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Integration tests for {@link LocalOzoneCluster}.
 */
class TestLocalOzoneClusterRuntime {

  private static final String KEY_CONTENT = "local ozone key content";

  @TempDir
  private Path tempDir;

  @Test
  void clusterStartsAndReusesExistingData() throws Exception {
    String volumeName = uniqueName("vol");
    String bucketName = uniqueName("bucket");
    String keyName = uniqueName("key");
    Path dataDir = tempDir.resolve("local-ozone-runtime");
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(dataDir)
        .setS3gEnabled(false)
        .setStartupTimeout(Duration.ofMinutes(2))
        .build();

    startRuntimeAndCreateKey(config, volumeName, bucketName, keyName);
    restartRuntimeAndVerifyKey(config, volumeName, bucketName, keyName);
  }

  @Test
  void formatNeverRejectsUninitializedScmOmStorage() throws Exception {
    Path dataDir = tempDir.resolve("local-ozone-runtime");
    LocalOzoneClusterConfig initialConfig =
        LocalOzoneClusterConfig.builder(dataDir).build();
    try (LocalOzoneCluster cluster = new LocalOzoneCluster(initialConfig, new OzoneConfiguration())) {
      cluster.prepareConfiguration();
    }

    LocalOzoneClusterConfig neverFormatConfig =
        LocalOzoneClusterConfig.builder(dataDir)
            .setFormatMode(LocalOzoneClusterConfig.FormatMode.NEVER)
            .setS3gEnabled(false)
            .build();

    IOException error = assertThrows(IOException.class, () -> {
      try (LocalOzoneCluster cluster = new LocalOzoneCluster(neverFormatConfig, new OzoneConfiguration())) {
        cluster.start();
      }
    });

    assertTrue(error.getMessage().contains("storage is not initialized"),
        error.getMessage());
  }

  @Test
  void ephemeralClusterStopUnregistersOmMetricsHookAndDeletesDataDir() throws Exception {
    Path dataDir = tempDir.resolve("ephemeral-clean-stop");
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(dataDir)
        .setS3gEnabled(false)
        .setEphemeral(true)
        .build();
    Runnable omMetricsHook;
    try (LocalOzoneCluster cluster = new LocalOzoneCluster(config, new OzoneConfiguration())) {
      cluster.start();
      assertTrue(Files.exists(dataDir));
      OzoneManager om = cluster.getOzoneManager();
      omMetricsHook = om.getOmMetricsShutdownHook();
      assertTrue(ShutdownHookManager.get().hasShutdownHook(omMetricsHook),
          "Running OM should have its metrics shutdown hook registered");
    }
    assertFalse(Files.exists(dataDir), "Ephemeral data dir must be deleted on close");
    assertFalse(ShutdownHookManager.get().hasShutdownHook(omMetricsHook),
        "Stopping local cluster must unregister the OM metrics shutdown hook");
    // Even if JVM shutdown was already in progress when stop() ran, invoking the hook after stop must be a no-op.
    omMetricsHook.run();
    assertFalse(Files.exists(dataDir),
        "Invoking OM metrics shutdown hook after stop must not recreate deleted ephemeral data dir");
  }

  @Test
  void independentUnconfiguredClientWritesSingleAndMultiBlockKeysWithStandaloneReplication() throws Exception {
    Path dataDir = tempDir.resolve("unconfigured-client-multiblock");
    OzoneConfiguration serverSeed = new OzoneConfiguration();
    // Use 1 MiB blocks so a 2.5 MiB write exercises multi-block allocateBlock on an unconfigured client.
    serverSeed.set(OZONE_SCM_BLOCK_SIZE, "1MB");
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(dataDir)
        .setS3gEnabled(false)
        .setEphemeral(true)
        .build();
    try (LocalOzoneCluster cluster = new LocalOzoneCluster(config, serverSeed)) {
      cluster.start();

      // Intentionally construct a raw OzoneConfiguration with ONLY the OM address (defaulting to RATIS/THREE).
      OzoneConfiguration independentClientConf = new OzoneConfiguration();
      independentClientConf.set(OZONE_OM_ADDRESS_KEY,
          cluster.getDisplayHost() + ":" + cluster.getOmPort());

      String volumeName = uniqueName("vol");
      String bucketName = uniqueName("bucket");
      byte[] smallPayload = "unconfigured-client-small".getBytes(UTF_8);
      byte[] multiBlockPayload = new byte[(2 * 1024 * 1024) + 512 * 1024];
      for (int i = 0; i < multiBlockPayload.length; i++) {
        multiBlockPayload[i] = (byte) ((i * 31 + 17) & 0xFF);
      }

      try (OzoneClient client = OzoneClientFactory.getRpcClient(independentClientConf)) {
        client.getObjectStore().createVolume(volumeName);
        OzoneVolume volume = client.getObjectStore().getVolume(volumeName);
        volume.createBucket(bucketName,
            BucketArgs.newBuilder().setBucketLayout(BucketLayout.FILE_SYSTEM_OPTIMIZED).build());
        OzoneBucket bucket = volume.getBucket(bucketName);

        try (OutputStream out = bucket.createKey("nested/small.txt", smallPayload.length)) {
          out.write(smallPayload);
        }
        // Pass size 0 so CreateKey allocates zero initial blocks and streaming forces allocateBlock RPCs.
        try (OutputStream out = bucket.createKey("nested/streamed.bin", 0)) {
          out.write(multiBlockPayload);
        }
        try (OutputStream out = bucket.createKey("nested/multiblock.bin", multiBlockPayload.length)) {
          out.write(multiBlockPayload);
        }

        ReplicationConfig standaloneOne =
            ReplicationConfig.fromTypeAndFactor(ReplicationType.STAND_ALONE, ReplicationFactor.ONE);
        OzoneKeyDetails smallDetails = bucket.getKey("nested/small.txt");
        assertEquals(standaloneOne, smallDetails.getReplicationConfig());
        OzoneKeyDetails streamedDetails = bucket.getKey("nested/streamed.bin");
        assertEquals(standaloneOne, streamedDetails.getReplicationConfig());
        assertFalse(streamedDetails.getOzoneKeyLocations().isEmpty(),
            "Zero-initial-size write must allocate blocks via allocateBlock");
        OzoneKeyDetails multiDetails = bucket.getKey("nested/multiblock.bin");
        assertEquals(standaloneOne, multiDetails.getReplicationConfig());
        assertTrue(multiDetails.getOzoneKeyLocations().size() >= 3,
            "2.5 MiB write with 1 MiB block size should allocate multiple blocks");

        try (InputStream in = bucket.readKey("nested/streamed.bin")) {
          assertArrayEquals(multiBlockPayload, in.readAllBytes());
        }
        try (InputStream in = bucket.readKey("nested/multiblock.bin")) {
          assertArrayEquals(multiBlockPayload, in.readAllBytes());
        }
        OzoneBucket refreshedBucket = volume.getBucket(bucketName);
        assertEquals(smallPayload.length + 2L * multiBlockPayload.length, refreshedBucket.getUsedBytes(),
            "Quota accounting must match 1x STAND_ALONE/ONE replication");
      }
    }
  }

  private void startRuntimeAndCreateKey(LocalOzoneClusterConfig config,
      String volumeName, String bucketName, String keyName) throws Exception {
    try (LocalOzoneCluster cluster = new LocalOzoneCluster(config, new OzoneConfiguration())) {
      OzoneConfiguration clientConf =
          cluster.prepareConfiguration().getConfiguration();
      cluster.start();

      assertEquals(config.getDatanodes(), cluster.getDatanodeCount());
      assertServicePortsReachable(cluster);

      try (OzoneClient client = OzoneClientFactory.getRpcClient(clientConf)) {
        OzoneBucket bucket =
            DataTestUtil.createVolumeAndBucket(client, volumeName, bucketName);
        // Writing and reading back a key proves the datanodes registered and
        // SCM left safe mode, so the cluster is actually usable.
        DataTestUtil.createKey(bucket, keyName, KEY_CONTENT.getBytes(UTF_8));
        assertEquals(KEY_CONTENT, DataTestUtil.getKey(bucket, keyName));
      }
    }
  }

  private void restartRuntimeAndVerifyKey(LocalOzoneClusterConfig config,
      String volumeName, String bucketName, String keyName) throws Exception {
    try (LocalOzoneCluster cluster = new LocalOzoneCluster(config, new OzoneConfiguration())) {
      OzoneConfiguration clientConf =
          cluster.prepareConfiguration().getConfiguration();
      cluster.start();

      assertEquals(config.getDatanodes(), cluster.getDatanodeCount());
      assertServicePortsReachable(cluster);

      try (OzoneClient client = OzoneClientFactory.getRpcClient(clientConf)) {
        OzoneVolume volume = client.getObjectStore().getVolume(volumeName);
        OzoneBucket bucket = volume.getBucket(bucketName);
        assertEquals(bucketName, bucket.getName());
        // Key data written before the restart is still readable from the
        // persistent datanode storage.
        assertEquals(KEY_CONTENT, DataTestUtil.getKey(bucket, keyName));
      }
    }
  }

  private static void assertServicePortsReachable(LocalOzoneCluster cluster)
      throws IOException {
    assertTrue(cluster.getScmPort() > 0);
    assertTrue(cluster.getOmPort() > 0);
    assertPortReachable(cluster.getDisplayHost(), cluster.getScmPort());
    assertPortReachable(cluster.getDisplayHost(), cluster.getOmPort());
  }

  private static void assertPortReachable(String host, int port)
      throws IOException {
    try (Socket socket = new Socket()) {
      socket.connect(new InetSocketAddress(host, port), 1_000);
    }
  }

  private static String uniqueName(String prefix) {
    return prefix + UUID.randomUUID().toString().replace("-", "");
  }
}
