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

import static org.apache.hadoop.hdds.HddsConfigKeys.HDDS_DATANODE_CLIENT_ADDRESS_KEY;
import static org.apache.hadoop.hdds.HddsConfigKeys.HDDS_DATANODE_CLIENT_BIND_HOST_KEY;
import static org.apache.hadoop.hdds.HddsConfigKeys.HDDS_DATANODE_HANDLER_COUNT_KEY;
import static org.apache.hadoop.hdds.HddsConfigKeys.HDDS_DATANODE_HTTP_ADDRESS_KEY;
import static org.apache.hadoop.hdds.HddsConfigKeys.HDDS_DATANODE_HTTP_BIND_HOST_KEY;
import static org.apache.hadoop.hdds.HddsConfigKeys.HDDS_DATANODE_HTTP_ENABLED_KEY;
import static org.apache.hadoop.hdds.HddsConfigKeys.HDDS_DATANODE_READ_THREADPOOL_KEY;
import static org.apache.hadoop.hdds.HddsConfigKeys.HDDS_HEARTBEAT_INTERVAL;
import static org.apache.hadoop.hdds.HddsConfigKeys.HDDS_INITIAL_HEARTBEAT_INTERVAL;
import static org.apache.hadoop.hdds.HddsConfigKeys.HDDS_SCM_SAFEMODE_MIN_DATANODE;
import static org.apache.hadoop.hdds.HddsConfigKeys.HDDS_SCM_SAFEMODE_PIPELINE_CREATION;
import static org.apache.hadoop.hdds.HddsConfigKeys.HDDS_SCM_SAFEMODE_RULE_REFRESH_INTERVAL;
import static org.apache.hadoop.hdds.HddsConfigKeys.HDDS_SCM_WAIT_TIME_AFTER_SAFE_MODE_EXIT;
import static org.apache.hadoop.hdds.ratis.RatisHelper.HDDS_DATANODE_RATIS_PREFIX_KEY;
import static org.apache.hadoop.hdds.recon.ReconConfigKeys.OZONE_RECON_ADDRESS_KEY;
import static org.apache.hadoop.hdds.recon.ReconConfigKeys.OZONE_RECON_DATANODE_ADDRESS_KEY;
import static org.apache.hadoop.hdds.recon.ReconConfigKeys.OZONE_RECON_DATANODE_BIND_HOST_KEY;
import static org.apache.hadoop.hdds.recon.ReconConfigKeys.OZONE_RECON_HTTPS_ADDRESS_KEY;
import static org.apache.hadoop.hdds.recon.ReconConfigKeys.OZONE_RECON_HTTP_ADDRESS_KEY;
import static org.apache.hadoop.hdds.recon.ReconConfigKeys.OZONE_RECON_TASK_SAFEMODE_WAIT_THRESHOLD;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.HDDS_CONTAINER_RATIS_ENABLED_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.HDDS_CONTAINER_RATIS_NUM_CONTAINER_OP_EXECUTORS_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.HDDS_CONTAINER_RATIS_NUM_WRITE_CHUNK_THREADS_PER_VOLUME;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.HDDS_DATANODE_DIR_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_BLOCK_CLIENT_ADDRESS_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_BLOCK_CLIENT_BIND_HOST_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_BLOCK_HANDLER_COUNT_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_BLOCK_READ_THREADPOOL_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_CLIENT_ADDRESS_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_CLIENT_BIND_HOST_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_CLIENT_HANDLER_COUNT_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_CLIENT_READ_THREADPOOL_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_CONTAINER_SIZE;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_CONTAINER_SIZE_DEFAULT;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_DATANODE_ADDRESS_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_DATANODE_BIND_HOST_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_DATANODE_HANDLER_COUNT_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_DATANODE_READ_THREADPOOL_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_DB_DIRS;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_GRPC_BIND_HOST_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_GRPC_PORT_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_HA_PREFIX;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_HA_RATIS_LEADER_READY_CHECK_INTERVAL;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_HA_RATIS_SERVER_RPC_FIRST_ELECTION_TIMEOUT;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_HA_RATIS_SNAPSHOT_DIR;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_HA_RATIS_STORAGE_DIR;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_HTTPS_ADDRESS_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_HTTPS_BIND_HOST_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_HTTP_ADDRESS_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_HTTP_BIND_HOST_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_HTTP_ENABLED_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_NAMES;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_RATIS_PORT_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_SECURITY_SERVICE_ADDRESS_KEY;
import static org.apache.hadoop.hdds.scm.ScmConfigKeys.OZONE_SCM_SECURITY_SERVICE_BIND_HOST_KEY;
import static org.apache.hadoop.hdds.server.http.BaseHttpServer.SERVER_DIR;
import static org.apache.hadoop.ozone.OzoneConfigKeys.HDDS_CONTAINER_IPC_BIND_HOST_KEY;
import static org.apache.hadoop.ozone.OzoneConfigKeys.HDDS_CONTAINER_IPC_PORT;
import static org.apache.hadoop.ozone.OzoneConfigKeys.HDDS_CONTAINER_RATIS_ADMIN_PORT;
import static org.apache.hadoop.ozone.OzoneConfigKeys.HDDS_CONTAINER_RATIS_DATANODE_STORAGE_DIR;
import static org.apache.hadoop.ozone.OzoneConfigKeys.HDDS_CONTAINER_RATIS_DATASTREAM_PORT;
import static org.apache.hadoop.ozone.OzoneConfigKeys.HDDS_CONTAINER_RATIS_IPC_PORT;
import static org.apache.hadoop.ozone.OzoneConfigKeys.HDDS_CONTAINER_RATIS_SERVER_PORT;
import static org.apache.hadoop.ozone.OzoneConfigKeys.HDDS_DATANODE_METADATA_ROCKSDB_CACHE_SIZE;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_HTTP_BASEDIR;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_HTTP_POLICY_DEFAULT;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_HTTP_POLICY_KEY;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_METADATA_DIRS;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_METADATA_STORE_ROCKSDB_CF_WRITE_BUFFER_SIZE;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_REPLICATION;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_REPLICATION_TYPE;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_S3_VOLUME_NAME;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_S3_VOLUME_NAME_DEFAULT;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_SCM_BLOCK_SIZE;
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_SCM_BLOCK_SIZE_DEFAULT;
import static org.apache.hadoop.ozone.OzoneConsts.OZONE_RATIS_SNAPSHOT_DIR;
import static org.apache.hadoop.ozone.common.Storage.StorageState.INITIALIZED;
import static org.apache.hadoop.ozone.container.common.statemachine.DatanodeConfiguration.HDDS_DATANODE_VOLUME_MIN_FREE_SPACE;
import static org.apache.hadoop.ozone.container.common.statemachine.DatanodeConfiguration.HDDS_DATANODE_VOLUME_MIN_FREE_SPACE_HARD_LIMIT_PERCENT;
import static org.apache.hadoop.ozone.container.common.statemachine.DatanodeConfiguration.HDDS_DATANODE_VOLUME_MIN_FREE_SPACE_PERCENT;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_ADDRESS_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_DB_DIRS;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_GRPC_PORT_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_HANDLER_COUNT_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_HA_PREFIX;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_HTTPS_ADDRESS_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_HTTPS_BIND_HOST_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_HTTP_ADDRESS_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_HTTP_BIND_HOST_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_HTTP_ENABLED_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_RATIS_MINIMUM_TIMEOUT_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_RATIS_PORT_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_RATIS_SNAPSHOT_DIR;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_RATIS_STORAGE_DIR;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_READ_THREADPOOL_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_S3_GPRC_SERVER_ENABLED;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_SNAPSHOT_DIFF_DB_DIR;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_TRANSPORT_CLASS;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_OM_TRANSPORT_CLASS_DEFAULT;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_SERVER_DEFAULT_REPLICATION_FORCE_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_SERVER_DEFAULT_REPLICATION_KEY;
import static org.apache.hadoop.ozone.om.OMConfigKeys.OZONE_SERVER_DEFAULT_REPLICATION_TYPE_KEY;
import static org.apache.hadoop.ozone.s3.S3GatewayConfigKeys.OZONE_S3G_HTTPS_ADDRESS_KEY;
import static org.apache.hadoop.ozone.s3.S3GatewayConfigKeys.OZONE_S3G_HTTPS_BIND_HOST_KEY;
import static org.apache.hadoop.ozone.s3.S3GatewayConfigKeys.OZONE_S3G_HTTP_ADDRESS_KEY;
import static org.apache.hadoop.ozone.s3.S3GatewayConfigKeys.OZONE_S3G_HTTP_BIND_HOST_KEY;
import static org.apache.hadoop.ozone.s3.S3GatewayConfigKeys.OZONE_S3G_HTTP_ENABLED_KEY;
import static org.apache.hadoop.ozone.s3.S3GatewayConfigKeys.OZONE_S3G_STANDARD_STORAGE_CLASS_USE_CLIENT_DEFAULT_KEY;
import static org.apache.hadoop.ozone.s3.S3GatewayConfigKeys.OZONE_S3G_WEBADMIN_HTTPS_ADDRESS_KEY;
import static org.apache.hadoop.ozone.s3.S3GatewayConfigKeys.OZONE_S3G_WEBADMIN_HTTPS_BIND_HOST_KEY;
import static org.apache.hadoop.ozone.s3.S3GatewayConfigKeys.OZONE_S3G_WEBADMIN_HTTP_ADDRESS_KEY;
import static org.apache.hadoop.ozone.s3.S3GatewayConfigKeys.OZONE_S3G_WEBADMIN_HTTP_BIND_HOST_KEY;
import static org.apache.hadoop.ozone.s3.S3GatewayConfigKeys.OZONE_S3G_WEBADMIN_HTTP_ENABLED_KEY;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.DirectoryStream;
import java.nio.file.FileStore;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import java.util.function.IntPredicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.hadoop.hdds.HddsUtils;
import org.apache.hadoop.hdds.client.ReplicationFactor;
import org.apache.hadoop.hdds.client.ReplicationType;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.conf.StorageUnit;
import org.apache.hadoop.hdds.conf.TimeDurationUtil;
import org.apache.hadoop.hdds.protocol.proto.StorageContainerLocationProtocolProtos.SafeModeRuleStatusProto;
import org.apache.hadoop.hdds.scm.node.NodeStatus;
import org.apache.hadoop.hdds.scm.proxy.SCMClientConfig;
import org.apache.hadoop.hdds.scm.server.SCMStorageConfig;
import org.apache.hadoop.hdds.scm.server.StorageContainerManager;
import org.apache.hadoop.hdds.server.http.HttpConfig;
import org.apache.hadoop.hdds.tracing.TracingUtil;
import org.apache.hadoop.hdds.utils.IOUtils;
import org.apache.hadoop.hdds.utils.db.managed.ManagedRocksObjectUtils;
import org.apache.hadoop.metrics2.lib.DefaultMetricsSystem;
import org.apache.hadoop.ozone.HddsDatanodeService;
import org.apache.hadoop.ozone.OmUtils;
import org.apache.hadoop.ozone.OzoneSecurityUtil;
import org.apache.hadoop.ozone.common.Storage;
import org.apache.hadoop.ozone.container.common.statemachine.DatanodeConfiguration;
import org.apache.hadoop.ozone.container.replication.ReplicationServer;
import org.apache.hadoop.ozone.om.OMStorage;
import org.apache.hadoop.ozone.om.OzoneManager;
import org.apache.hadoop.ozone.om.helpers.BucketLayout;
import org.apache.hadoop.ozone.om.protocolPB.OmTransportFactory;
import org.apache.hadoop.ozone.s3.Gateway;
import org.apache.hadoop.ozone.s3.LocalS3CorsPolicy;
import org.apache.hadoop.ozone.s3.signature.LocalS3AuthVerifier;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.ratis.util.TimeDuration;
import org.apache.ratis.util.function.CheckedSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Starts the SCM, OM, datanode, and optional S3 Gateway and Recon portion of the {@code ozone local} runtime.
 */
public final class LocalOzoneCluster implements LocalOzoneRuntime {

  private static final Logger LOG =
      LoggerFactory.getLogger(LocalOzoneCluster.class);

  static final String PORTS_STATE_FILE_NAME = "ports.properties";
  static final String LOCK_FILE_NAME = ".ozone-local.lock";

  private static final String METADATA_DIR_NAME = "metadata";
  private static final String SCM_DIR_NAME = "scm";
  private static final String OM_DIR_NAME = "om";
  private static final String OZONE_METADATA_DIR_NAME = "ozone-metadata";
  private static final String DATA_DIR_NAME = "data";
  private static final String RATIS_DIR_NAME = "ratis";
  private static final String DATANODE_DIR_PREFIX = "datanode-";
  private static final String SCM_CLIENT_PORT_KEY = "scm.client";
  private static final String SCM_BLOCK_PORT_KEY = "scm.block";
  private static final String SCM_DATANODE_PORT_KEY = "scm.datanode";
  private static final String SCM_SECURITY_PORT_KEY = "scm.security";
  private static final String SCM_HTTP_PORT_KEY = "scm.http";
  private static final String SCM_HTTPS_PORT_KEY = "scm.https";
  private static final String SCM_RATIS_PORT_KEY = "scm.ratis";
  private static final String SCM_GRPC_PORT_KEY = "scm.grpc";
  private static final String OM_RPC_PORT_KEY = "om.rpc";
  private static final String OM_HTTP_PORT_KEY = "om.http";
  private static final String OM_HTTPS_PORT_KEY = "om.https";
  private static final String OM_RATIS_PORT_KEY = "om.ratis";
  private static final String OM_GRPC_PORT_KEY = "om.grpc";
  private static final String S3G_HTTP_PORT_KEY = "s3g.http";
  private static final String S3G_WEBADMIN_HTTP_PORT_KEY = "s3g.web.http";
  private static final String RECON_HTTP_PORT_KEY = "recon.http";
  private static final String RECON_HTTPS_PORT_KEY = "recon.https";
  private static final String RECON_DATANODE_PORT_KEY = "recon.datanode";
  private static final String RECON_DIR_NAME = "recon";
  private static final String DATANODE_PORT_KEY_PREFIX = "dn.";
  private static final String DATANODE_HTTP_PORT_KEY_SUFFIX = "http";
  private static final String DATANODE_CLIENT_PORT_KEY_SUFFIX = "client";
  private static final String DATANODE_CONTAINER_IPC_PORT_KEY_SUFFIX = "container.ipc";
  private static final String DATANODE_RATIS_IPC_PORT_KEY_SUFFIX = "ratis.ipc";
  private static final String DATANODE_RATIS_ADMIN_PORT_KEY_SUFFIX = "ratis.admin";
  private static final String DATANODE_RATIS_SERVER_PORT_KEY_SUFFIX = "ratis.server";
  private static final String DATANODE_RATIS_DATASTREAM_PORT_KEY_SUFFIX = "ratis.datastream";
  private static final String DATANODE_REPLICATION_PORT_KEY_SUFFIX = "replication";
  private static final int LOCAL_RATIS_RPC_TIMEOUT_SECONDS = 1;
  static final String LOCAL_INITIAL_HEARTBEAT_INTERVAL_DEFAULT = "250ms";
  static final String LOCAL_SAFEMODE_REFRESH_INTERVAL_DEFAULT = "50ms";
  static final String LOCAL_SCM_LEADER_READY_CHECK_INTERVAL_DEFAULT = "25ms";
  static final String LOCAL_SCM_FIRST_ELECTION_TIMEOUT_DEFAULT = "100ms";
  static final String SCM_FIRST_ELECTION_TIMEOUT_MIN_KEY =
      OZONE_SCM_HA_PREFIX + ".raft.server.rpc.first-election.timeout.min";
  static final String SCM_FIRST_ELECTION_TIMEOUT_MAX_KEY =
      OZONE_SCM_HA_PREFIX + ".raft.server.rpc.first-election.timeout.max";
  static final String OM_FIRST_ELECTION_TIMEOUT_MIN_KEY =
      OZONE_OM_HA_PREFIX + ".raft.server.rpc.first-election.timeout.min";
  static final String OM_FIRST_ELECTION_TIMEOUT_MAX_KEY =
      OZONE_OM_HA_PREFIX + ".raft.server.rpc.first-election.timeout.max";
  private static final String OM_RATIS_TIMEOUT_MIN_KEY =
      OZONE_OM_HA_PREFIX + ".raft.server.rpc.timeout.min";
  private static final String OM_RATIS_TIMEOUT_MAX_KEY =
      OZONE_OM_HA_PREFIX + ".raft.server.rpc.timeout.max";
  static final String LOCAL_OM_FIRST_ELECTION_TIMEOUT_MIN_DEFAULT = "100ms";
  static final String LOCAL_OM_FIRST_ELECTION_TIMEOUT_MAX_DEFAULT = "200ms";
  static final String S3G_HEALTH_CHECK_PROBE_INTERVAL_KEY = "ozone.s3g.health-check.probe.interval";
  static final String LOCAL_S3G_HEALTH_CHECK_PROBE_INTERVAL_DEFAULT = "1s";
  // Block size stays <= 10% of container size so SCM reuse (used + block <= size) reaches the 90% DN close threshold.
  static final String LOCAL_CONTAINER_SIZE_DEFAULT = "1GB";
  static final String LOCAL_BLOCK_SIZE_DEFAULT = "64MB";
  static final String LOCAL_MIN_FREE_SPACE_DEFAULT = "512MB";
  static final String LOCAL_OM_HANDLER_COUNT_DEFAULT = "4";
  static final String LOCAL_SCM_HANDLER_COUNT_DEFAULT = "2";
  static final String LOCAL_DATANODE_HANDLER_COUNT_DEFAULT = "1";
  static final String LOCAL_RPC_READ_THREADPOOL_DEFAULT = "1";
  static final String LOCAL_RATIS_EXECUTOR_THREADS_DEFAULT = "2";
  static final String DATANODE_READ_CHUNK_THREADS_PER_VOLUME_KEY = "hdds.datanode.read.chunk.threads.per.volume";
  static final String LOCAL_DATANODE_READ_CHUNK_THREADS_DEFAULT = "4";
  static final String SCM_RATIS_GRPC_SERVER_HOST_KEY = OZONE_SCM_HA_PREFIX + ".raft.grpc.server.host";
  static final String OM_RATIS_GRPC_SERVER_HOST_KEY = OZONE_OM_HA_PREFIX + ".raft.grpc.server.host";
  static final String DN_RATIS_GRPC_SERVER_HOST_KEY = HDDS_DATANODE_RATIS_PREFIX_KEY + ".raft.grpc.server.host";
  static final String DN_RATIS_GRPC_CLIENT_HOST_KEY = HDDS_DATANODE_RATIS_PREFIX_KEY + ".raft.grpc.client.host";
  static final String DN_RATIS_GRPC_ADMIN_HOST_KEY = HDDS_DATANODE_RATIS_PREFIX_KEY + ".raft.grpc.admin.host";
  static final String RATIS_NETTY_EVENT_LOOP_THREADS_KEY =
      "org.apache.ratis.thirdparty.io.netty.eventLoopThreads";
  static final String LOCAL_RATIS_NETTY_EVENT_LOOP_THREADS_DEFAULT = "4";
  static final String WELD_EXECUTOR_THREAD_POOL_TYPE_KEY = "org.jboss.weld.executor.threadPoolType";
  static final String WELD_EXECUTOR_THREAD_POOL_SIZE_KEY = "org.jboss.weld.executor.threadPoolSize";
  static final String WELD_EXECUTOR_THREAD_POOL_KEEP_ALIVE_KEY = "org.jboss.weld.executor.threadPoolKeepAliveTime";
  static final String OM_RATIS_LOG_UNSAFE_FLUSH_KEY =
      OZONE_OM_HA_PREFIX + ".raft.server.log.unsafe-flush.enabled";
  static final String SCM_RATIS_LOG_UNSAFE_FLUSH_KEY =
      OZONE_SCM_HA_PREFIX + ".raft.server.log.unsafe-flush.enabled";
  static final String OM_RATIS_LOG_ASYNC_FLUSH_KEY =
      OZONE_OM_HA_PREFIX + ".raft.server.log.async-flush.enabled";
  static final String SCM_RATIS_LOG_ASYNC_FLUSH_KEY =
      OZONE_SCM_HA_PREFIX + ".raft.server.log.async-flush.enabled";
  static final String CLIENT_HBASE_ENHANCEMENTS_ALLOWED_KEY = "ozone.client.hbase.enhancements.allowed";
  static final String CLIENT_STREAM_PUTBLOCK_PIGGYBACKING_KEY = "ozone.client.stream.putblock.piggybacking";
  static final String CLIENT_STREAM_READBLOCK_ENABLE_KEY = "ozone.client.stream.readblock.enable";
  static final String CLIENT_STREAM_BUFFER_SIZE_KEY = "ozone.client.stream.buffer.size";
  static final String CLIENT_STREAM_BUFFER_FLUSH_SIZE_KEY = "ozone.client.stream.buffer.flush.size";
  static final String CLIENT_STREAM_BUFFER_MAX_SIZE_KEY = "ozone.client.stream.buffer.max.size";
  static final String CLIENT_STREAM_BUFFER_INCREMENT_KEY = "ozone.client.stream.buffer.increment";
  static final String LOCAL_CLIENT_STREAM_BUFFER_INCREMENT_DEFAULT = "256KB";
  private static final String CLIENT_STREAM_BUFFER_SIZE_DEFAULT = "4MB";
  private static final String CLIENT_STREAM_BUFFER_FLUSH_SIZE_DEFAULT = "16MB";
  private static final String CLIENT_STREAM_BUFFER_MAX_SIZE_DEFAULT = "32MB";
  private static final String CLIENT_STREAM_BUFFER_INCREMENT_DEFAULT = "0B";
  private static final long LOCAL_CLIENT_STREAM_BUFFER_INCREMENT_DEFAULT_BYTES = 256L * 1024L;
  static final String LOCAL_DATANODE_ROCKSDB_CACHE_SIZE_DEFAULT = "64MB";
  static final String LOCAL_ROCKSDB_WRITE_BUFFER_SIZE_DEFAULT = "8MB";
  private static final long SCM_CLIENT_MAX_RETRY_TIMEOUT_MILLIS = 30_000;
  private static final long READINESS_POLL_INTERVAL_MILLIS = 25;
  private static final long READINESS_LOG_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(5);

  private static final int MAX_PORT = 65_535;

  private static final String[] REQUIRED_PERSISTED_PORT_KEYS = {
      SCM_CLIENT_PORT_KEY,
      SCM_BLOCK_PORT_KEY,
      SCM_DATANODE_PORT_KEY,
      SCM_SECURITY_PORT_KEY,
      SCM_HTTP_PORT_KEY,
      SCM_HTTPS_PORT_KEY,
      SCM_RATIS_PORT_KEY,
      SCM_GRPC_PORT_KEY,
      OM_RPC_PORT_KEY,
      OM_HTTP_PORT_KEY,
      OM_HTTPS_PORT_KEY,
      OM_RATIS_PORT_KEY
  };

  private static final String[] DATANODE_PORT_KEY_SUFFIXES = {
      DATANODE_HTTP_PORT_KEY_SUFFIX,
      DATANODE_CLIENT_PORT_KEY_SUFFIX,
      DATANODE_CONTAINER_IPC_PORT_KEY_SUFFIX,
      DATANODE_RATIS_IPC_PORT_KEY_SUFFIX,
      DATANODE_RATIS_ADMIN_PORT_KEY_SUFFIX,
      DATANODE_RATIS_SERVER_PORT_KEY_SUFFIX,
      DATANODE_RATIS_DATASTREAM_PORT_KEY_SUFFIX,
      DATANODE_REPLICATION_PORT_KEY_SUFFIX
  };

  // Every datanode runs in this JVM and reserves DATANODE_PORT_KEY_SUFFIXES.length
  // local ports, so an unbounded count would exhaust local ports; cap it.
  static final int MAX_DATANODES = 20;

  private static final Set<String> SHIPPED_DEFAULT_RESOURCES = Collections.unmodifiableSet(
      OzoneConfiguration.getConfigurationResourceFiles().stream()
          .filter(resource -> resource.endsWith("-default.xml"))
          .collect(Collectors.toSet()));

  private static final String[] NO_ARGS = new String[0];
  // Tracks locked canonical data dirs in this JVM so same-JVM contenders fail without opening/closing
  // another FD on the lock file (on POSIX, closing any FD for an inode drops all fcntl locks in the process).
  private static final Map<Path, Long> ACTIVE_DATA_DIR_LOCKS = new ConcurrentHashMap<>();

  private final LocalOzoneClusterConfig config;
  private final OzoneConfiguration seedConfiguration;
  private final BucketProvisioner bucketProvisioner;
  private final CheckedSupplier<LocalReconController, IOException> reconControllerFactory;
  private final String s3BootstrapToken;
  private final Object lifecycleLock = new Object();
  private volatile boolean closed;
  private Thread activeStartupThread;
  private CountDownLatch activeStartupLatch;

  private PreparedConfiguration preparedConfiguration;
  private volatile StorageContainerManager scm;
  private volatile OzoneManager om;
  private Gateway s3Gateway;
  private volatile boolean localS3TrafficReady;
  private volatile boolean localS3Ready;
  private LocalReconController reconController;
  private final List<HddsDatanodeService> datanodes = new CopyOnWriteArrayList<>();
  private boolean previousMetricsMiniClusterMode;
  private boolean metricsMiniClusterModeEnabled;
  private Path lockedCanonicalDir;
  private FileChannel dataDirLockChannel;
  private FileLock dataDirLock;

  public LocalOzoneCluster(LocalOzoneClusterConfig config,
      OzoneConfiguration seedConfiguration) {
    this(config, seedConfiguration, null, LocalReconController::createIfAvailable, UUID.randomUUID().toString());
  }

  LocalOzoneCluster(LocalOzoneClusterConfig config, OzoneConfiguration seedConfiguration,
      BucketProvisioner bucketProvisioner) {
    this(config, seedConfiguration, Objects.requireNonNull(bucketProvisioner, "bucketProvisioner"),
        LocalReconController::createIfAvailable, UUID.randomUUID().toString());
  }

  LocalOzoneCluster(LocalOzoneClusterConfig config, OzoneConfiguration seedConfiguration,
      CheckedSupplier<LocalReconController, IOException> reconControllerFactory) {
    this(config, seedConfiguration, null,
        Objects.requireNonNull(reconControllerFactory, "reconControllerFactory"), UUID.randomUUID().toString());
  }

  private LocalOzoneCluster(LocalOzoneClusterConfig config, OzoneConfiguration seedConfiguration,
      BucketProvisioner bucketProvisioner,
      CheckedSupplier<LocalReconController, IOException> reconControllerFactory,
      String s3BootstrapToken) {
    this.config = Objects.requireNonNull(config, "config");
    this.seedConfiguration = new OzoneConfiguration(
        Objects.requireNonNull(seedConfiguration, "seedConfiguration"));
    this.reconControllerFactory = Objects.requireNonNull(reconControllerFactory, "reconControllerFactory");
    this.s3BootstrapToken = Objects.requireNonNull(s3BootstrapToken, "s3BootstrapToken");
    this.bucketProvisioner = bucketProvisioner != null ? bucketProvisioner
        : new LocalS3BucketProvisioner(
            config.getS3AccessKey(),
            config.getS3SecretKey(),
            config.getS3Region(),
            s3BootstrapToken);
  }

  interface BucketProvisioner {
    void ensureBucket(InetSocketAddress s3Address, String displayHost, String bucket, Duration timeout)
        throws IOException;

    default void ensureBucket(InetSocketAddress s3Address, String displayHost,
        LocalOzoneClusterConfig.BucketSpec bucketSpec, Duration timeout) throws IOException {
      ensureBucket(s3Address, displayHost, bucketSpec.getName(), timeout);
    }

    default void verifyS3GatewayReachable(InetSocketAddress s3Address, String displayHost, Duration timeout)
        throws IOException {
    }
  }

  @Override
  public void start() throws Exception {
    CountDownLatch startupLatch = new CountDownLatch(1);
    synchronized (lifecycleLock) {
      if (closed) {
        throw new IOException("Local Ozone cluster is already closed.");
      }
      if (scm != null && om != null) {
        return;
      }
      if (scm != null || om != null || activeStartupThread != null) {
        throw new IOException("Local Ozone cluster is partially started.");
      }
      activeStartupThread = Thread.currentThread();
      activeStartupLatch = startupLatch;
    }

    AsyncServiceStart<Gateway> s3gStart = null;
    AsyncServiceStart<List<HddsDatanodeService>> datanodesStart = null;
    try {
      long startupStartNanos = System.nanoTime();
      Duration startupTimeout = config.getStartupTimeout();
      enableSameJvmMetricsMode();
      PreparedConfiguration prepared = prepareConfiguration();
      checkNotClosedDuringStartup();
      initializeProcessGlobals(prepared.getConfiguration());
      if (config.isS3gEnabled()) {
        // S3 Gateway binds Jetty/Weld/Jersey without touching OM/DN; keep external traffic held until cluster is up.
        s3gStart = startS3GatewayAsync(new OzoneConfiguration(prepared.getConfiguration()), startupTimeout);
      }
      FutureTask<Void> rocksDbPreload = initializeStorage(prepared.getConfiguration());
      awaitRocksDbPreload(rocksDbPreload, remainingTimeout(startupStartNanos, startupTimeout), startupTimeout);
      checkNotClosedDuringStartup();
      startScm(new OzoneConfiguration(prepared.getConfiguration()));
      // Wait for local SCM leader before starting OM and datanodes so OM#getScmInfo avoids a 2s failover retry sleep.
      waitForScmLeader(remainingTimeout(startupStartNanos, startupTimeout), startupTimeout);
      checkNotClosedDuringStartup();
      // OM and datanodes depend only on SCM, so boot them concurrently.
      datanodesStart = startDatanodesAsync(prepared.getDatanodeConfigurations());
      startOm(new OzoneConfiguration(prepared.getConfiguration()));
      List<HddsDatanodeService> startedDatanodes =
          datanodesStart.await(remainingTimeout(startupStartNanos, startupTimeout), startupTimeout);
      datanodesStart = null;
      datanodes.addAll(startedDatanodes);
      waitForClusterReadiness(remainingTimeout(startupStartNanos, startupTimeout), startupTimeout);
      checkNotClosedDuringStartup();
      if (config.isReconEnabled()) {
        startRecon(new OzoneConfiguration(prepared.getConfiguration()),
            remainingTimeout(startupStartNanos, startupTimeout), startupTimeout);
      }
      if (s3gStart != null) {
        s3Gateway = s3gStart.await(remainingTimeout(startupStartNanos, startupTimeout), startupTimeout);
        s3gStart = null;
        localS3TrafficReady = true;
        waitForS3GatewayReadiness(remainingTimeout(startupStartNanos, startupTimeout), startupTimeout);
        verifyS3GatewayReachable(startupStartNanos, startupTimeout);
        provisionInitialBuckets(startupStartNanos, startupTimeout);
        checkNotClosedDuringStartup();
        localS3Ready = true;
        s3Gateway.releaseLocalStartupGate(true);
      }
    } catch (Exception | Error ex) {
      // Roll back without latching closed: the caller's close() still owns the
      // ephemeral data dir lifecycle.
      if (datanodesStart != null) {
        datanodesStart.cancelAndCleanup();
      }
      if (s3gStart != null && s3Gateway == null) {
        s3gStart.cancelAndCleanup();
      }
      stopServices();
      throw ex;
    } finally {
      synchronized (lifecycleLock) {
        activeStartupThread = null;
        activeStartupLatch = null;
      }
      startupLatch.countDown();
    }
  }

  private void checkNotClosedDuringStartup() throws IOException {
    if (closed) {
      throw new IOException("Local Ozone cluster was closed during startup.");
    }
  }

  PreparedConfiguration prepareConfiguration() throws IOException {
    if (preparedConfiguration != null) {
      return preparedConfiguration;
    }

    // Every rejection of user input, validateStorageLayout() and the port/disk checks included, runs before
    // prepareStorageLayout(), which clears the data dir in format mode ALWAYS.
    requireSupportedDatanodeCount();
    validateBuckets();
    validateCorsConfig();
    validateEndpointFile();
    validateStorageLayout();
    LocalReconController resolvedReconController = config.isReconEnabled() ? reconControllerFactory.get() : null;
    OzoneConfiguration conf = new OzoneConfiguration(seedConfiguration);
    configureLocalDefaults(conf);
    validateLocalS3AuthConfig(conf);
    validateFirstElectionTimeouts(conf);
    validateStorageSizingConfig(conf);

    acquireDataDirLock();
    PersistedPortState persistedPorts = loadPersistedPortState();
    PortAllocator portAllocator = new PortAllocator(
        excludedDynamicPorts(persistedPorts), config.getBindHost(),
        config.isS3gEnabled() ? config.getS3BindHost() : null);
    int scmPort = configureScm(conf, persistedPorts, portAllocator);
    int omPort = configureOm(conf, persistedPorts, portAllocator);
    int s3gPort = configureS3Gateway(conf, persistedPorts, portAllocator);
    int reconPort = configureRecon(conf, persistedPorts, portAllocator, resolvedReconController);
    List<OzoneConfiguration> datanodeConfigurations =
        configureDatanodes(conf, persistedPorts, portAllocator);
    validateAvailableDiskSpace(config.getDataDir(), conf, config.getFormatMode());

    prepareStorageLayout();
    createServiceDirectories();
    persistedPorts.store();
    reconController = resolvedReconController;
    preparedConfiguration = new PreparedConfiguration(conf, scmPort, omPort, s3gPort, reconPort,
        datanodeConfigurations);
    return preparedConfiguration;
  }

  @Override
  public String getDisplayHost() {
    String host = config.getHost();
    if (LocalOzoneClusterConfig.WILDCARD_HOST.equals(host)) {
      return LocalOzoneClusterConfig.DEFAULT_HOST;
    }
    if ("::".equals(host) || "[::]".equals(host)) {
      return "::1";
    }
    return stripBrackets(host);
  }

  /**
   * Returns the client-reachable host for the S3 Gateway listener. When {@code --s3-bind-host}
   * binds a specific interface different from {@code --bind-host} (such as {@code ::1} or
   * {@code 127.0.0.2}), advertises that bound host if {@link #getDisplayHost()} does not resolve
   * to it.
   */
  String getS3DisplayHost() {
    String displayHost = getDisplayHost();
    String s3BindHost = stripBrackets(config.getS3BindHost());
    String bindHost = stripBrackets(config.getBindHost());
    if (s3BindHost.equals(bindHost) || LocalOzoneClusterConfig.WILDCARD_HOST.equals(s3BindHost)) {
      return displayHost;
    }
    if ("::".equals(s3BindHost)) {
      return isIpv6Resolvable(displayHost) ? displayHost : "::1";
    }
    InetSocketAddress bound = getS3gBoundAddress();
    if (bound != null && bound.getAddress() != null) {
      InetAddress boundAddress = bound.getAddress();
      if (boundAddress.isAnyLocalAddress()) {
        if (boundAddress instanceof Inet6Address) {
          return isIpv6Resolvable(displayHost) ? displayHost : "::1";
        }
        return displayHost;
      }
      if (hostResolvesTo(displayHost, boundAddress)) {
        return displayHost;
      }
      return s3BindHost;
    }
    try {
      InetAddress target = InetAddress.getByName(s3BindHost);
      if (hostResolvesTo(displayHost, target)) {
        return displayHost;
      }
    } catch (IOException ignored) {
      // Fall back to the explicitly configured S3 bind host.
    }
    return s3BindHost;
  }

  private static String stripBrackets(String host) {
    if (host != null && host.startsWith("[") && host.endsWith("]")) {
      return host.substring(1, host.length() - 1);
    }
    return host;
  }

  private static boolean isIpv6Resolvable(String host) {
    try {
      for (InetAddress candidate : InetAddress.getAllByName(host)) {
        if (candidate instanceof Inet6Address) {
          return true;
        }
      }
    } catch (IOException ignored) {
      return false;
    }
    return false;
  }

  private static boolean hostResolvesTo(String host, InetAddress target) {
    try {
      for (InetAddress candidate : InetAddress.getAllByName(host)) {
        if (target.equals(candidate)) {
          return true;
        }
      }
    } catch (IOException ignored) {
      return false;
    }
    return false;
  }

  @Override
  public int getScmPort() {
    return scm.getClientRpcAddress().getPort();
  }

  @Override
  public int getOmPort() {
    return om.getOmRpcServerAddr().getPort();
  }

  OzoneManager getOzoneManager() {
    return om;
  }

  @Override
  public String getOfsUri() {
    return "ofs://" + address(getDisplayHost(), getOmPort()) + "/" + resolveS3VolumeName();
  }

  private String resolveS3VolumeName() {
    OzoneConfiguration conf = preparedConfiguration != null
        ? preparedConfiguration.getConfiguration() : seedConfiguration;
    String volume = conf.getTrimmed(OZONE_S3_VOLUME_NAME, OZONE_S3_VOLUME_NAME_DEFAULT);
    return volume.isEmpty() ? OZONE_S3_VOLUME_NAME_DEFAULT : volume;
  }

  /**
   * Returns the number of running datanodes.
   */
  public int getDatanodeCount() {
    return datanodes.size();
  }

  @Override
  public int getS3gPort() {
    InetSocketAddress address = getS3gBoundAddress();
    return address != null ? address.getPort() : -1;
  }

  @Override
  public String getS3Endpoint() {
    int port = getS3gPort();
    return port > 0 ? "http://" + address(getS3DisplayHost(), port) : "";
  }

  @Override
  public String getS3HealthEndpoint() {
    if (s3Gateway == null || !s3Gateway.isHealthCheckEnabled()) {
      return "";
    }
    String s3Host = getS3DisplayHost();
    if (s3Gateway.isLocalHealthEndpointActive()) {
      int s3Port = getS3gPort();
      return s3Port > 0 ? "http://" + address(s3Host, s3Port) + "/-/ready" : "";
    }
    InetSocketAddress webAdminAddress = s3Gateway.getWebAdminHttpAddress();
    if (webAdminAddress == null || webAdminAddress.getPort() <= 0) {
      return "";
    }
    return "http://" + address(s3Host, webAdminAddress.getPort()) + "/health/ready";
  }

  /** Returns the bound S3 Gateway HTTP address, or null when the S3 Gateway is not running. */
  InetSocketAddress getS3gBoundAddress() {
    return s3Gateway != null ? s3Gateway.getHttpAddress() : null;
  }

  /** Returns the bound S3 Gateway webadmin HTTP address, or null when webadmin is disabled or stopped. */
  InetSocketAddress getS3WebAdminBoundAddress() {
    return s3Gateway != null ? s3Gateway.getWebAdminHttpAddress() : null;
  }

  /** Returns the OM bucket layout for a bucket under the effective S3 volume. */
  BucketLayout getS3BucketLayout(String bucketName) throws IOException {
    return om.getBucketInfo(resolveS3VolumeName(), bucketName).getBucketLayout();
  }

  @Override
  public int getReconPort() {
    if (!config.isReconEnabled()) {
      return -1;
    }
    return preparedConfiguration == null ? config.getReconPort() : preparedConfiguration.getReconPort();
  }

  @Override
  public String getReconEndpoint() {
    if (!config.isReconEnabled()) {
      return "";
    }
    return "http://" + address(getDisplayHost(), getReconPort());
  }

  @Override
  public void close() throws IOException {
    Thread startingThread;
    CountDownLatch startingLatch;
    synchronized (lifecycleLock) {
      if (closed) {
        return;
      }
      closed = true;
      startingThread = activeStartupThread;
      startingLatch = activeStartupLatch;
    }

    boolean startupUnwound = true;
    if (startingThread != null && startingThread != Thread.currentThread() && startingLatch != null) {
      startingThread.interrupt();
      try {
        startupUnwound = startingLatch.await(15L, TimeUnit.SECONDS);
      } catch (InterruptedException ex) {
        startupUnwound = false;
        Thread.currentThread().interrupt();
      }
      if (!startupUnwound) {
        LOG.warn("Timed out waiting for local Ozone startup thread to unwind before closing.");
      }
    }

    synchronized (lifecycleLock) {
      try {
        stopServices();
      } finally {
        // Ephemeral mode deletes the data dir only when this instance acquired the lock and startup has unwound.
        if (config.isEphemeral() && dataDirLock != null && startupUnwound) {
          deleteEphemeralDataDir();
        } else {
          releaseDataDirLock();
        }
      }
    }
  }

  private void deleteEphemeralDataDir() {
    Path dataDir = config.getDataDir();
    Path parent = dataDir.getParent();
    if (parent != null && !Files.isSymbolicLink(dataDir)) {
      Path tombstone = parent.resolve(".ozone-local-deleting-" + UUID.randomUUID());
      try {
        // Detach dataDir atomically while still holding the lock so a concurrent process cannot race into it.
        Files.move(dataDir, tombstone, StandardCopyOption.ATOMIC_MOVE);
        releaseDataDirLock();
        deleteDirectory(tombstone);
        return;
      } catch (IOException ex) {
        LOG.debug("Falling back to in-place ephemeral cleanup for {}: {}", dataDir, ex.getMessage());
      }
    }
    try {
      clearDirectoryExcept(dataDir, lockFile());
    } catch (IOException ex) {
      LOG.warn("Failed to clear local Ozone data dir {} during shutdown.", dataDir, ex);
    } finally {
      releaseDataDirLock();
    }
    try {
      Files.deleteIfExists(lockFile());
      Files.deleteIfExists(dataDir);
    } catch (IOException ex) {
      LOG.warn("Failed to delete local Ozone data dir {} during shutdown.", dataDir, ex);
    }
  }

  private void stopServices() {
    localS3Ready = false;
    localS3TrafficReady = false;
    try {
      // Logged rather than closeQuietly: stopServices() is also the start() rollback, where a silent
      // failure hides leaked threads and ports.
      IOUtils.close(LOG, this::stopS3Gateway, this::stopRecon, this::stopDatanodes, this::stopOm, this::stopScm);
    } finally {
      restoreSameJvmMetricsMode();
    }
  }

  private void stopS3Gateway() throws Exception {
    Gateway service = s3Gateway;
    s3Gateway = null;
    if (service != null) {
      service.releaseLocalStartupGate(false);
      service.stop();
    }
  }

  private void stopRecon() {
    LocalReconController service = reconController;
    reconController = null;
    if (service != null) {
      service.stop();
    }
  }

  private void stopDatanodes() {
    List<HddsDatanodeService> snapshot = new ArrayList<>(datanodes);
    datanodes.clear();
    stopDatanodeList(snapshot);
  }

  private static void stopDatanodeList(List<HddsDatanodeService> services) {
    List<AutoCloseable> stoppers = new ArrayList<>();
    for (int i = services.size() - 1; i >= 0; i--) {
      HddsDatanodeService service = services.get(i);
      stoppers.add(() -> {
        service.stop();
        service.join();
      });
    }
    services.clear();
    IOUtils.close(LOG, stoppers);
  }

  private void stopOm() {
    OzoneManager service = om;
    om = null;
    if (service != null && service.stop()) {
      service.join();
    }
  }

  private void stopScm() {
    StorageContainerManager service = scm;
    scm = null;
    if (service != null) {
      service.stop();
      service.join();
    }
  }

  private void configureLocalDefaults(OzoneConfiguration conf) throws IOException {
    if (config.isS3gEnabled() || config.isReconEnabled()) {
      // getS3Endpoint() and getReconEndpoint() advertise the HTTP listener, which a policy without HTTP leaves unbound.
      HttpConfig.Policy httpPolicy =
          HttpConfig.Policy.fromString(conf.get(OZONE_HTTP_POLICY_KEY, OZONE_HTTP_POLICY_DEFAULT));
      if (httpPolicy != null && !httpPolicy.isHttpEnabled()) {
        rejectUserConfigured(conf, OZONE_HTTP_POLICY_KEY, "HTTP_ONLY or HTTP_AND_HTTPS");
      }
    }
    conf.set(OZONE_METADATA_DIRS, metadataDir().toString());
    // SCM and OM share one configuration and JVM, so the Jetty base dir is a
    // single service-neutral location; Jetty keeps per-context temp dirs.
    conf.setIfUnset(OZONE_HTTP_BASEDIR, metadataDir() + SERVER_DIR);
    setLocalOverrideReplication(conf, OZONE_REPLICATION, ReplicationFactor.ONE);
    setLocalOverride(conf, OZONE_REPLICATION_TYPE, ReplicationType.STAND_ALONE.name());
    setLocalOverrideReplication(conf, OZONE_SERVER_DEFAULT_REPLICATION_KEY, ReplicationFactor.ONE);
    setLocalOverride(conf, OZONE_SERVER_DEFAULT_REPLICATION_TYPE_KEY,
        ReplicationType.STAND_ALONE.name());
    // External OFS/Hadoop/Ozone clients default to RATIS/THREE when unconfigured; force local STAND_ALONE/ONE on OM
    // so dual-protocol `ozone fs -put "$OFS_URI/..."` and Spark/Iceberg clients work zero-config on a single datanode.
    conf.setIfUnset(OZONE_SERVER_DEFAULT_REPLICATION_FORCE_KEY, "true");
    setLocalOverride(conf, HDDS_CONTAINER_RATIS_ENABLED_KEY, false);
    // A single-node local cluster can heartbeat aggressively; this speeds
    // datanode registration and safe-mode exit.
    setLocalOverrideDuration(conf, HDDS_HEARTBEAT_INTERVAL, "1s");
    conf.setIfUnset(HDDS_INITIAL_HEARTBEAT_INTERVAL, LOCAL_INITIAL_HEARTBEAT_INTERVAL_DEFAULT);
    setLocalOverride(conf, HDDS_SCM_SAFEMODE_PIPELINE_CREATION, false);
    setLocalOverride(conf, HDDS_SCM_SAFEMODE_MIN_DATANODE, config.getDatanodes());
    conf.setIfUnset(HDDS_SCM_SAFEMODE_RULE_REFRESH_INTERVAL, LOCAL_SAFEMODE_REFRESH_INTERVAL_DEFAULT);
    setLocalOverrideDuration(conf, OZONE_OM_RATIS_MINIMUM_TIMEOUT_KEY,
        LOCAL_RATIS_RPC_TIMEOUT_SECONDS + "s");
    setLocalOverrideDuration(conf, HDDS_SCM_WAIT_TIME_AFTER_SAFE_MODE_EXIT, "3s");
    if (!isUserConfigured(conf, SCM_FIRST_ELECTION_TIMEOUT_MIN_KEY)) {
      conf.setIfUnset(OZONE_SCM_HA_RATIS_SERVER_RPC_FIRST_ELECTION_TIMEOUT,
          LOCAL_SCM_FIRST_ELECTION_TIMEOUT_DEFAULT);
    } else {
      // Preserve the 1s base when a user overrides only the raw SCM first-election minimum so max stays >= min.
      conf.setIfUnset(OZONE_SCM_HA_RATIS_SERVER_RPC_FIRST_ELECTION_TIMEOUT, "1s");
    }
    if (!isUserConfigured(conf, OM_FIRST_ELECTION_TIMEOUT_MIN_KEY)
        && !isUserConfigured(conf, OM_FIRST_ELECTION_TIMEOUT_MAX_KEY)) {
      conf.set(OM_FIRST_ELECTION_TIMEOUT_MIN_KEY, LOCAL_OM_FIRST_ELECTION_TIMEOUT_MIN_DEFAULT);
      conf.set(OM_FIRST_ELECTION_TIMEOUT_MAX_KEY, LOCAL_OM_FIRST_ELECTION_TIMEOUT_MAX_DEFAULT);
    }
    conf.setIfUnset(OZONE_SCM_HA_RATIS_LEADER_READY_CHECK_INTERVAL,
        LOCAL_SCM_LEADER_READY_CHECK_INTERVAL_DEFAULT);
    // Shipped 5 GB container + max(20 GB, 2% capacity) free-space defaults reject writes on typical local disks.
    conf.setIfUnset(OZONE_SCM_CONTAINER_SIZE, LOCAL_CONTAINER_SIZE_DEFAULT);
    conf.setIfUnset(OZONE_SCM_BLOCK_SIZE, LOCAL_BLOCK_SIZE_DEFAULT);
    conf.setIfUnset(HDDS_DATANODE_VOLUME_MIN_FREE_SPACE, LOCAL_MIN_FREE_SPACE_DEFAULT);
    conf.setIfUnset(HDDS_DATANODE_VOLUME_MIN_FREE_SPACE_PERCENT, "0");
    conf.setIfUnset(HDDS_DATANODE_VOLUME_MIN_FREE_SPACE_HARD_LIMIT_PERCENT, "0");
    configureLocalFootprintDefaults(conf);
    configureLocalPerformanceDefaults(conf);

    SCMClientConfig scmClientConfig = conf.getObject(SCMClientConfig.class);
    scmClientConfig.setMaxRetryTimeout(SCM_CLIENT_MAX_RETRY_TIMEOUT_MILLIS);
    conf.setFromObject(scmClientConfig);
  }

  private void configureLocalFootprintDefaults(OzoneConfiguration conf) throws IOException {
    // Shipped RPC servers pre-allocate 460+ handler/reader threads for separate daemons; size them for one JVM.
    conf.setIfUnset(OZONE_OM_HANDLER_COUNT_KEY, LOCAL_OM_HANDLER_COUNT_DEFAULT);
    conf.setIfUnset(OZONE_OM_READ_THREADPOOL_KEY, LOCAL_RPC_READ_THREADPOOL_DEFAULT);
    conf.setIfUnset(OZONE_SCM_CLIENT_HANDLER_COUNT_KEY, LOCAL_SCM_HANDLER_COUNT_DEFAULT);
    conf.setIfUnset(OZONE_SCM_CLIENT_READ_THREADPOOL_KEY, LOCAL_RPC_READ_THREADPOOL_DEFAULT);
    conf.setIfUnset(OZONE_SCM_BLOCK_HANDLER_COUNT_KEY, LOCAL_SCM_HANDLER_COUNT_DEFAULT);
    conf.setIfUnset(OZONE_SCM_BLOCK_READ_THREADPOOL_KEY, LOCAL_RPC_READ_THREADPOOL_DEFAULT);
    conf.setIfUnset(OZONE_SCM_DATANODE_HANDLER_COUNT_KEY, LOCAL_SCM_HANDLER_COUNT_DEFAULT);
    conf.setIfUnset(OZONE_SCM_DATANODE_READ_THREADPOOL_KEY, LOCAL_RPC_READ_THREADPOOL_DEFAULT);
    conf.setIfUnset(HDDS_DATANODE_HANDLER_COUNT_KEY, LOCAL_DATANODE_HANDLER_COUNT_DEFAULT);
    conf.setIfUnset(HDDS_DATANODE_READ_THREADPOOL_KEY, LOCAL_RPC_READ_THREADPOOL_DEFAULT);
    if (usesHadoopRpcOmTransport(conf)) {
      conf.setIfUnset(OZONE_OM_S3_GPRC_SERVER_ENABLED, "false");
    }
    if (config.isReconEnabled()) {
      // Recon pulls OM/SCM checkpoints and scrapes datanode /jmx over HTTP.
      setLocalOverride(conf, OZONE_SCM_HTTP_ENABLED_KEY, true);
      setLocalOverride(conf, OZONE_OM_HTTP_ENABLED_KEY, true);
      setLocalOverride(conf, HDDS_DATANODE_HTTP_ENABLED_KEY, true);
    } else {
      conf.setIfUnset(OZONE_SCM_HTTP_ENABLED_KEY, "false");
      conf.setIfUnset(OZONE_OM_HTTP_ENABLED_KEY, "false");
      conf.setIfUnset(HDDS_DATANODE_HTTP_ENABLED_KEY, "false");
    }
    conf.setIfUnset(HDDS_CONTAINER_RATIS_NUM_WRITE_CHUNK_THREADS_PER_VOLUME, LOCAL_RATIS_EXECUTOR_THREADS_DEFAULT);
    conf.setIfUnset(HDDS_CONTAINER_RATIS_NUM_CONTAINER_OP_EXECUTORS_KEY, LOCAL_RATIS_EXECUTOR_THREADS_DEFAULT);
    conf.setIfUnset(DATANODE_READ_CHUNK_THREADS_PER_VOLUME_KEY, LOCAL_DATANODE_READ_CHUNK_THREADS_DEFAULT);
    // Keep per-server Ratis gRPC boss/worker group sizes unset (0) so SCM/OM/DN share gRPC's pooled Netty
    // event loop (sized via RATIS_NETTY_EVENT_LOOP_THREADS_KEY) and avoid 3 x 2s quiet-period shutdown stalls.
    conf.setIfUnset(HDDS_DATANODE_METADATA_ROCKSDB_CACHE_SIZE, LOCAL_DATANODE_ROCKSDB_CACHE_SIZE_DEFAULT);
    conf.setIfUnset(OZONE_METADATA_STORE_ROCKSDB_CF_WRITE_BUFFER_SIZE, LOCAL_ROCKSDB_WRITE_BUFFER_SIZE_DEFAULT);
  }

  private void configureLocalPerformanceDefaults(OzoneConfiguration conf) throws IOException {
    // Piggybacking PutBlock onto WriteChunk eliminates a separate gRPC round-trip on small/medium object puts.
    // Only enable piggybacking when the user has not explicitly disabled ozone.client.hbase.enhancements.allowed.
    conf.setIfUnset(CLIENT_HBASE_ENHANCEMENTS_ALLOWED_KEY, "true");
    if (conf.getBoolean(CLIENT_HBASE_ENHANCEMENTS_ALLOWED_KEY, false)) {
      conf.setIfUnset(CLIENT_STREAM_PUTBLOCK_PIGGYBACKING_KEY, "true");
    }
    // Streaming ReadBlock eliminates per-chunk read round-trips on local single-datanode reads.
    conf.setIfUnset(CLIENT_STREAM_READBLOCK_ENABLE_KEY, "true");
    // Allocate direct chunk buffers incrementally in 256KB steps only when effective stream.buffer.size > 256KB,
    // matching OzoneClientConfig#validate() (bufferIncrement < streamBufferSize).
    long streamBufferSizeBytes =
        parseStorageSizeBytes(conf, CLIENT_STREAM_BUFFER_SIZE_KEY, CLIENT_STREAM_BUFFER_SIZE_DEFAULT);
    if (streamBufferSizeBytes > LOCAL_CLIENT_STREAM_BUFFER_INCREMENT_DEFAULT_BYTES) {
      conf.setIfUnset(CLIENT_STREAM_BUFFER_INCREMENT_KEY, LOCAL_CLIENT_STREAM_BUFFER_INCREMENT_DEFAULT);
    }
    if (config.getDurabilityMode() == LocalOzoneClusterConfig.DurabilityMode.STANDARD) {
      // Standard mode guarantees OM/SCM Raft log fsyncs and rejects conflicting unsafe-flush overrides.
      setLocalOverride(conf, OM_RATIS_LOG_UNSAFE_FLUSH_KEY, false);
      setLocalOverride(conf, SCM_RATIS_LOG_UNSAFE_FLUSH_KEY, false);
    } else {
      if (config.isDurabilityModeExplicit()) {
        setLocalOverride(conf, OM_RATIS_LOG_UNSAFE_FLUSH_KEY, true);
        setLocalOverride(conf, SCM_RATIS_LOG_UNSAFE_FLUSH_KEY, true);
      } else {
        conf.setIfUnset(OM_RATIS_LOG_UNSAFE_FLUSH_KEY, "true");
        conf.setIfUnset(SCM_RATIS_LOG_UNSAFE_FLUSH_KEY, "true");
      }
      // Ratis rejects enabling both unsafe-flush and async-flush; validate before formatting storage.
      if (conf.getBoolean(OM_RATIS_LOG_UNSAFE_FLUSH_KEY, false)) {
        setLocalOverride(conf, OM_RATIS_LOG_ASYNC_FLUSH_KEY, false);
      }
      if (conf.getBoolean(SCM_RATIS_LOG_UNSAFE_FLUSH_KEY, false)) {
        setLocalOverride(conf, SCM_RATIS_LOG_ASYNC_FLUSH_KEY, false);
      }
    }
  }

  private static boolean usesHadoopRpcOmTransport(OzoneConfiguration conf) {
    if (ServiceLoader.load(OmTransportFactory.class).iterator().hasNext()) {
      return false;
    }
    return OZONE_OM_TRANSPORT_CLASS_DEFAULT.equals(
        conf.get(OZONE_OM_TRANSPORT_CLASS, OZONE_OM_TRANSPORT_CLASS_DEFAULT));
  }

  /**
   * Sets a value the local runtime requires and rejects a user-configured conflict. Unlike
   * {@link OzoneConfiguration#setIfUnset(String, String)}, which keeps explicit user values,
   * this fails fast on conflicting settings. The typed overloads compare through the accessor
   * the services read the key with, so an equivalent spelling is not a conflict.
   */
  private void setLocalOverride(OzoneConfiguration conf, String key, String value)
      throws IOException {
    // Configuration#unset() keeps the key's source, so a null value is unconfigured, not a conflict.
    // Trimmed because Hadoop keeps XML whitespace and the value is rewritten below anyway.
    String configured = conf.get(key);
    if (configured != null && !value.equals(configured.trim())) {
      rejectUserConfigured(conf, key, value);
    }
    conf.set(key, value);
  }

  private void setLocalOverride(OzoneConfiguration conf, String key, boolean value)
      throws IOException {
    // The default is the negation so a value getBoolean() cannot parse counts as a conflict.
    String configured = conf.get(key);
    if (configured != null && conf.getBoolean(key, !value) != value) {
      rejectUserConfigured(conf, key, String.valueOf(value));
    }
    conf.setBoolean(key, value);
  }

  private void setLocalOverride(OzoneConfiguration conf, String key, int value)
      throws IOException {
    String configured = conf.get(key);
    if (configured != null && !matchesInt(conf, key, value)) {
      rejectUserConfigured(conf, key, String.valueOf(value));
    }
    conf.setInt(key, value);
  }

  private void setLocalOverrideDuration(OzoneConfiguration conf, String key, String value)
      throws IOException {
    long requiredMillis = TimeDurationUtil.getTimeDurationHelper(key, value, TimeUnit.MILLISECONDS);
    String configured = conf.get(key);
    if (configured != null && !matchesDuration(conf, key, configured, requiredMillis)) {
      rejectUserConfigured(conf, key, value);
    }
    conf.set(key, value);
  }

  private void setLocalOverrideReplication(OzoneConfiguration conf, String key,
      ReplicationFactor value) throws IOException {
    String configured = conf.get(key);
    if (configured != null && parseReplicationFactor(configured) != value) {
      rejectUserConfigured(conf, key, value.name());
    }
    conf.set(key, value.name());
  }

  private static void rejectUserConfigured(OzoneConfiguration conf, String key, String required)
      throws IOException {
    String source = userConfiguredSource(conf, key);
    if (source == null) {
      return;
    }
    throw new IOException("ozone local requires " + key + "=" + required
        + ", but it is set to " + conf.get(key) + " (source: " + source
        + "). Remove or change that setting.");
  }

  private static boolean matchesInt(OzoneConfiguration conf, String key, int value) {
    try {
      return conf.getInt(key, value) == value;
    } catch (NumberFormatException unreadable) {
      return false;
    }
  }

  private static boolean matchesDuration(OzoneConfiguration conf, String key, String configured,
      long requiredMillis) {
    if (lacksTimeUnit(configured)) {
      return false;
    }
    try {
      return conf.getTimeDuration(key, requiredMillis, TimeUnit.MILLISECONDS) == requiredMillis;
    } catch (NumberFormatException unreadable) {
      return false;
    }
  }

  /**
   * {@link TimeDurationUtil#getDuration} reads a bare number in the caller's unit with only a warning,
   * so "120" would mean 120 milliseconds. Every unit suffix it accepts ends in a letter.
   */
  static boolean lacksTimeUnit(String value) {
    String trimmed = value.trim();
    return !trimmed.isEmpty() && Character.isDigit(trimmed.charAt(trimmed.length() - 1));
  }

  /** Accepts both spellings {@link org.apache.hadoop.hdds.client.ReplicationConfig#parse} does, "1" and "ONE". */
  private static ReplicationFactor parseReplicationFactor(String value) {
    String trimmed = value.trim();
    try {
      return ReplicationFactor.valueOf(Integer.parseInt(trimmed));
    } catch (IllegalArgumentException notNumeric) {
      try {
        return ReplicationFactor.valueOf(trimmed);
      } catch (IllegalArgumentException notNamed) {
        return null;
      }
    }
  }

  /**
   * Source of the value the user chose for {@code key}, or null when its last source is a shipped
   * {@code *-default.xml} classpath resource. The comparison is exact: Configuration records a classpath
   * resource by its bare name, and {@link OzoneLocal#setConfigurationPath} absolutizes a {@code --conf}
   * path so a file with the same name stays a user choice.
   */
  private static boolean isUserConfigured(OzoneConfiguration conf, String key) {
    return conf.get(key) != null && userConfiguredSource(conf, key) != null;
  }

  private static String userConfiguredSource(OzoneConfiguration conf, String key) {
    String[] sources = conf.getPropertySources(key);
    if (sources == null || sources.length == 0) {
      return null;
    }
    String source = sources[sources.length - 1];
    return SHIPPED_DEFAULT_RESOURCES.contains(source) ? null : source;
  }

  private int configureScm(OzoneConfiguration conf,
      PersistedPortState persistedPorts, PortAllocator portAllocator)
      throws IOException {
    int scmClientPort = reservePort(portAllocator, persistedPorts,
        SCM_CLIENT_PORT_KEY, config.getScmPort());
    int scmBlockPort = reservePort(portAllocator, persistedPorts,
        SCM_BLOCK_PORT_KEY, 0);
    int scmDatanodePort = reservePort(portAllocator, persistedPorts,
        SCM_DATANODE_PORT_KEY, 0);
    int scmSecurityPort = reservePort(portAllocator, persistedPorts,
        SCM_SECURITY_PORT_KEY, 0);
    int scmHttpPort = reservePort(portAllocator, persistedPorts,
        SCM_HTTP_PORT_KEY, 0);
    int scmHttpsPort = reservePort(portAllocator, persistedPorts,
        SCM_HTTPS_PORT_KEY, 0);
    int scmRatisPort = reservePort(portAllocator, persistedPorts,
        SCM_RATIS_PORT_KEY, 0);
    int scmGrpcPort = reservePort(portAllocator, persistedPorts,
        SCM_GRPC_PORT_KEY, 0);

    conf.set(OZONE_SCM_CLIENT_ADDRESS_KEY,
        address(config.getHost(), scmClientPort));
    conf.set(OZONE_SCM_CLIENT_BIND_HOST_KEY, config.getBindHost());
    conf.set(OZONE_SCM_BLOCK_CLIENT_ADDRESS_KEY,
        address(config.getHost(), scmBlockPort));
    conf.set(OZONE_SCM_BLOCK_CLIENT_BIND_HOST_KEY, config.getBindHost());
    conf.set(OZONE_SCM_DATANODE_ADDRESS_KEY,
        address(config.getHost(), scmDatanodePort));
    conf.set(OZONE_SCM_DATANODE_BIND_HOST_KEY, config.getBindHost());
    conf.set(OZONE_SCM_SECURITY_SERVICE_ADDRESS_KEY,
        address(config.getHost(), scmSecurityPort));
    conf.set(OZONE_SCM_SECURITY_SERVICE_BIND_HOST_KEY, config.getBindHost());
    conf.set(OZONE_SCM_HTTP_ADDRESS_KEY,
        address(config.getHost(), scmHttpPort));
    conf.set(OZONE_SCM_HTTP_BIND_HOST_KEY, config.getBindHost());
    conf.set(OZONE_SCM_HTTPS_ADDRESS_KEY,
        address(config.getHost(), scmHttpsPort));
    conf.set(OZONE_SCM_HTTPS_BIND_HOST_KEY, config.getBindHost());
    conf.setInt(OZONE_SCM_RATIS_PORT_KEY, scmRatisPort);
    if (!isWildcardHost(config.getBindHost())) {
      conf.set(SCM_RATIS_GRPC_SERVER_HOST_KEY, config.getBindHost());
    }
    conf.set(OZONE_SCM_GRPC_BIND_HOST_KEY, config.getBindHost());
    conf.setInt(OZONE_SCM_GRPC_PORT_KEY, scmGrpcPort);
    conf.setStrings(OZONE_SCM_NAMES,
        address(config.getHost(), scmDatanodePort));
    configureScmStorage(conf);
    return scmClientPort;
  }

  private void configureScmStorage(OzoneConfiguration conf) {
    Path scmDir = config.getDataDir().resolve(SCM_DIR_NAME);
    Path scmMetadataDir = scmDir.resolve(OZONE_METADATA_DIR_NAME);

    conf.setIfUnset(OZONE_SCM_DB_DIRS,
        scmDir.resolve(DATA_DIR_NAME).toString());
    conf.setIfUnset(OZONE_SCM_HA_RATIS_STORAGE_DIR,
        scmDir.resolve(RATIS_DIR_NAME).toString());
    conf.setIfUnset(OZONE_SCM_HA_RATIS_SNAPSHOT_DIR,
        scmMetadataDir.resolve(OZONE_RATIS_SNAPSHOT_DIR).toString());
  }

  private int configureOm(OzoneConfiguration conf,
      PersistedPortState persistedPorts, PortAllocator portAllocator)
      throws IOException {
    int omRpcPort = reservePort(portAllocator, persistedPorts, OM_RPC_PORT_KEY,
        config.getOmPort());
    int omHttpPort = reservePort(portAllocator, persistedPorts,
        OM_HTTP_PORT_KEY, 0);
    int omHttpsPort = reservePort(portAllocator, persistedPorts,
        OM_HTTPS_PORT_KEY, 0);
    int omRatisPort = reservePort(portAllocator, persistedPorts,
        OM_RATIS_PORT_KEY, 0);
    int omGrpcPort = reservePort(portAllocator, persistedPorts, OM_GRPC_PORT_KEY, 0);

    conf.set(OZONE_OM_ADDRESS_KEY, address(config.getHost(), omRpcPort));
    conf.set(OZONE_OM_HTTP_ADDRESS_KEY, address(config.getHost(), omHttpPort));
    conf.set(OZONE_OM_HTTP_BIND_HOST_KEY, config.getBindHost());
    conf.set(OZONE_OM_HTTPS_ADDRESS_KEY,
        address(config.getHost(), omHttpsPort));
    conf.set(OZONE_OM_HTTPS_BIND_HOST_KEY, config.getBindHost());
    conf.setInt(OZONE_OM_RATIS_PORT_KEY, omRatisPort);
    if (!isWildcardHost(config.getBindHost())) {
      conf.set(OM_RATIS_GRPC_SERVER_HOST_KEY, config.getBindHost());
    }
    conf.setInt(OZONE_OM_GRPC_PORT_KEY, omGrpcPort);
    configureOmStorage(conf);
    return omRpcPort;
  }

  private void configureOmStorage(OzoneConfiguration conf) {
    Path omDir = config.getDataDir().resolve(OM_DIR_NAME);
    Path omMetadataDir = omDir.resolve(OZONE_METADATA_DIR_NAME);

    conf.setIfUnset(OZONE_OM_DB_DIRS, omDir.resolve(DATA_DIR_NAME).toString());
    conf.setIfUnset(OZONE_OM_RATIS_STORAGE_DIR,
        omDir.resolve(RATIS_DIR_NAME).toString());
    conf.setIfUnset(OZONE_OM_RATIS_SNAPSHOT_DIR,
        omMetadataDir.resolve(OZONE_RATIS_SNAPSHOT_DIR).toString());
    conf.setIfUnset(OZONE_OM_SNAPSHOT_DIFF_DB_DIR,
        omMetadataDir.toString());
  }

  private int configureS3Gateway(OzoneConfiguration conf, PersistedPortState persistedPorts,
      PortAllocator portAllocator) throws IOException {
    if (!config.isS3gEnabled()) {
      return -1;
    }
    // getS3gPort() reads the port back off this listener.
    setLocalOverride(conf, OZONE_S3G_HTTP_ENABLED_KEY, true);
    // Local S3 exposes headless single-port readiness on the S3 listener, so s3g-web is disabled by default.
    conf.setIfUnset(OZONE_S3G_WEBADMIN_HTTP_ENABLED_KEY, "false");
    // S3StorageType maps an explicit STANDARD to RATIS/THREE regardless of the local STAND_ALONE/ONE replication.
    setLocalOverride(conf, OZONE_S3G_STANDARD_STORAGE_CLASS_USE_CLIENT_DEFAULT_KEY, true);
    conf.setIfUnset(S3G_HEALTH_CHECK_PROBE_INTERVAL_KEY, LOCAL_S3G_HEALTH_CHECK_PROBE_INTERVAL_DEFAULT);

    int s3gHttpPort = reservePort(portAllocator, persistedPorts, S3G_HTTP_PORT_KEY, config.getS3gPort());
    int s3gWebHttpPort = reservePort(portAllocator, persistedPorts, S3G_WEBADMIN_HTTP_PORT_KEY, 0);

    // HTTPS addresses stay on port 0: the printed endpoint is HTTP, so HTTPS needs no stable port.
    conf.set(OZONE_S3G_HTTP_ADDRESS_KEY, address(config.getHost(), s3gHttpPort));
    conf.set(OZONE_S3G_HTTP_BIND_HOST_KEY, config.getS3BindHost());
    conf.set(OZONE_S3G_HTTPS_ADDRESS_KEY, address(config.getHost(), 0));
    conf.set(OZONE_S3G_HTTPS_BIND_HOST_KEY, config.getS3BindHost());
    conf.set(OZONE_S3G_WEBADMIN_HTTP_ADDRESS_KEY, address(config.getHost(), s3gWebHttpPort));
    conf.set(OZONE_S3G_WEBADMIN_HTTP_BIND_HOST_KEY, config.getS3BindHost());
    conf.set(OZONE_S3G_WEBADMIN_HTTPS_ADDRESS_KEY, address(config.getHost(), 0));
    conf.set(OZONE_S3G_WEBADMIN_HTTPS_BIND_HOST_KEY, config.getS3BindHost());
    return s3gHttpPort;
  }

  private int configureRecon(OzoneConfiguration conf, PersistedPortState persistedPorts,
      PortAllocator portAllocator, LocalReconController controller) throws IOException {
    if (!config.isReconEnabled()) {
      return -1;
    }
    // getReconEndpoint() advertises this listener.
    setLocalOverride(conf, controller.httpEnabledConfigKey(), true);
    Path reconDir = config.getDataDir().resolve(RECON_DIR_NAME);
    controller.configureStorageAndBindHosts(conf, reconDir, config.getBindHost());

    int reconHttpPort = reservePort(portAllocator, persistedPorts, RECON_HTTP_PORT_KEY, config.getReconPort());
    int reconHttpsPort = reservePort(portAllocator, persistedPorts, RECON_HTTPS_PORT_KEY, 0);
    int reconDatanodePort = reservePort(portAllocator, persistedPorts, RECON_DATANODE_PORT_KEY, 0);

    conf.set(OZONE_RECON_ADDRESS_KEY, address(config.getHost(), reconDatanodePort));
    conf.set(OZONE_RECON_DATANODE_ADDRESS_KEY, address(config.getHost(), reconDatanodePort));
    conf.set(OZONE_RECON_DATANODE_BIND_HOST_KEY, config.getBindHost());
    conf.set(OZONE_RECON_HTTP_ADDRESS_KEY, address(config.getHost(), reconHttpPort));
    conf.set(OZONE_RECON_HTTPS_ADDRESS_KEY, address(config.getHost(), reconHttpsPort));
    // Recon's start-up blocks until it leaves safe mode and an empty local cluster never leaves
    // it on its own, so the shipped 300s default would stall every start for five minutes.
    setLocalOverrideDuration(conf, OZONE_RECON_TASK_SAFEMODE_WAIT_THRESHOLD, "10s");
    return reconHttpPort;
  }

  private List<OzoneConfiguration> configureDatanodes(OzoneConfiguration conf,
      PersistedPortState persistedPorts, PortAllocator portAllocator)
      throws IOException {
    List<OzoneConfiguration> datanodeConfigurations =
        new ArrayList<>(config.getDatanodes());
    for (int index = 0; index < config.getDatanodes(); index++) {
      datanodeConfigurations.add(
          configureDatanode(conf, index, persistedPorts, portAllocator));
    }
    return datanodeConfigurations;
  }

  private OzoneConfiguration configureDatanode(OzoneConfiguration conf,
      int index, PersistedPortState persistedPorts,
      PortAllocator portAllocator) throws IOException {
    OzoneConfiguration dnConf = new OzoneConfiguration(conf);
    configureDatanodeStorage(dnConf, index);

    dnConf.set(HDDS_DATANODE_HTTP_ADDRESS_KEY, address(config.getHost(),
        reserveDatanodePort(portAllocator, persistedPorts, index,
            DATANODE_HTTP_PORT_KEY_SUFFIX)));
    dnConf.set(HDDS_DATANODE_HTTP_BIND_HOST_KEY, config.getBindHost());
    dnConf.set(HDDS_DATANODE_CLIENT_ADDRESS_KEY, address(config.getHost(),
        reserveDatanodePort(portAllocator, persistedPorts, index,
            DATANODE_CLIENT_PORT_KEY_SUFFIX)));
    dnConf.set(HDDS_DATANODE_CLIENT_BIND_HOST_KEY, config.getBindHost());
    dnConf.set(HDDS_CONTAINER_IPC_BIND_HOST_KEY, config.getBindHost());
    dnConf.setInt(HDDS_CONTAINER_IPC_PORT,
        reserveDatanodePort(portAllocator, persistedPorts, index,
            DATANODE_CONTAINER_IPC_PORT_KEY_SUFFIX));
    int ratisPort = reserveDatanodePort(portAllocator, persistedPorts, index, DATANODE_RATIS_IPC_PORT_KEY_SUFFIX);
    int ratisAdminPort = reserveSharedDatanodeRatisPort(portAllocator, persistedPorts, index,
        DATANODE_RATIS_ADMIN_PORT_KEY_SUFFIX, ratisPort);
    int ratisServerPort = reserveSharedDatanodeRatisPort(portAllocator, persistedPorts, index,
        DATANODE_RATIS_SERVER_PORT_KEY_SUFFIX, ratisPort);
    dnConf.setInt(HDDS_CONTAINER_RATIS_IPC_PORT, ratisPort);
    dnConf.setInt(HDDS_CONTAINER_RATIS_ADMIN_PORT, ratisAdminPort);
    dnConf.setInt(HDDS_CONTAINER_RATIS_SERVER_PORT, ratisServerPort);
    if (!isWildcardHost(config.getBindHost())) {
      dnConf.set(DN_RATIS_GRPC_SERVER_HOST_KEY, config.getBindHost());
      dnConf.set(DN_RATIS_GRPC_CLIENT_HOST_KEY, config.getBindHost());
      dnConf.set(DN_RATIS_GRPC_ADMIN_HOST_KEY, config.getBindHost());
    }
    dnConf.setInt(HDDS_CONTAINER_RATIS_DATASTREAM_PORT,
        reserveDatanodePort(portAllocator, persistedPorts, index,
            DATANODE_RATIS_DATASTREAM_PORT_KEY_SUFFIX));

    ReplicationServer.ReplicationConfig replicationConfig =
        dnConf.getObject(ReplicationServer.ReplicationConfig.class);
    replicationConfig.setBindHost(config.getBindHost());
    replicationConfig.setPort(reserveDatanodePort(portAllocator,
        persistedPorts, index, DATANODE_REPLICATION_PORT_KEY_SUFFIX));
    dnConf.setFromObject(replicationConfig);
    return dnConf;
  }

  private void configureDatanodeStorage(OzoneConfiguration dnConf, int index) {
    Path datanodeDir = config.getDataDir()
        .resolve(DATANODE_DIR_PREFIX + index);
    Path datanodeMetadataDir = datanodeDir.resolve(OZONE_METADATA_DIR_NAME);

    dnConf.set(OZONE_METADATA_DIRS, datanodeMetadataDir.toString());
    // Each datanode gets its own Jetty base dir so same-JVM HTTP servers do
    // not share unpacked web resources.
    dnConf.set(OZONE_HTTP_BASEDIR, datanodeMetadataDir + SERVER_DIR);
    dnConf.set(HDDS_DATANODE_DIR_KEY,
        datanodeDir.resolve(DATA_DIR_NAME).toString());
    dnConf.set(HDDS_CONTAINER_RATIS_DATANODE_STORAGE_DIR,
        datanodeDir.resolve(RATIS_DIR_NAME).toString());
  }

  private FutureTask<Void> initializeStorage(OzoneConfiguration conf) throws IOException {
    SCMStorageConfig scmStorage = new SCMStorageConfig(conf);
    OMStorage omStorage = new OMStorage(conf);
    String clusterId = resolveClusterId(scmStorage, omStorage);
    boolean freshScmStorage = scmStorage.getState() != INITIALIZED;
    if (freshScmStorage) {
      requireStorageFormatting("SCM");
    }
    FutureTask<Void> rocksDbPreload = freshScmStorage
        ? startRocksDbPreload(ManagedRocksObjectUtils::loadRocksDBLibrary) : null;
    try {
      String scmId = initializeScmStorage(conf, scmStorage, clusterId);
      initializeOmStorage(conf, omStorage, clusterId, scmId);
      return rocksDbPreload;
    } catch (IOException | RuntimeException | Error ex) {
      if (rocksDbPreload != null) {
        rocksDbPreload.cancel(true);
      }
      throw ex;
    }
  }

  static FutureTask<Void> startRocksDbPreload(Runnable loader) {
    FutureTask<Void> task = new FutureTask<>(loader, null);
    Thread thread = new Thread(task, "local-rocksdb-preload");
    thread.setDaemon(true);
    thread.start();
    return task;
  }

  static void awaitRocksDbPreload(FutureTask<Void> preload, Duration timeout, Duration reportedTimeout)
      throws Exception {
    if (preload == null) {
      return;
    }
    if (timeout.isZero() || timeout.isNegative()) {
      preload.cancel(true);
      throw new IOException("Timed out after " + reportedTimeout + " waiting for RocksDB native library loading.");
    }
    try {
      preload.get(TimeUnit.NANOSECONDS.convert(timeout), TimeUnit.NANOSECONDS);
    } catch (TimeoutException ex) {
      preload.cancel(true);
      throw new IOException("Timed out after " + reportedTimeout + " waiting for RocksDB native library loading.", ex);
    } catch (InterruptedException ex) {
      preload.cancel(true);
      Thread.currentThread().interrupt();
      throw ex;
    } catch (ExecutionException ex) {
      Throwable cause = ex.getCause();
      if (cause instanceof Error) {
        throw (Error) cause;
      }
      if (cause instanceof Exception) {
        throw (Exception) cause;
      }
      throw new IOException("Failed to load RocksDB native library.", cause);
    }
  }

  private String resolveClusterId(SCMStorageConfig scmStorage,
      OMStorage omStorage) throws IOException {
    String scmClusterId = initializedClusterId(scmStorage);
    String omClusterId = initializedClusterId(omStorage);
    if (scmClusterId != null && omClusterId != null
        && !scmClusterId.equals(omClusterId)) {
      throw new IOException("Local Ozone SCM cluster ID " + scmClusterId
          + " does not match OM cluster ID " + omClusterId + ".");
    }
    // Reuse an initialized component's cluster ID so local metadata survives
    // restarting with a partially formatted data directory.
    if (scmClusterId != null) {
      return scmClusterId;
    }
    if (omClusterId != null) {
      return omClusterId;
    }
    return UUID.randomUUID().toString();
  }

  private String initializeScmStorage(OzoneConfiguration conf,
      SCMStorageConfig scmStorage, String clusterId) throws IOException {
    if (scmStorage.getState() != INITIALIZED) {
      requireStorageFormatting("SCM");
    }
    // scmInit formats storage before Ratis so a crash between the two is
    // recoverable, and re-initializes Ratis for a half-formatted directory.
    if (!StorageContainerManager.scmInit(conf, clusterId)) {
      throw new IOException("SCM initialization failed for local Ozone; see the SCM log for the cause.");
    }
    return new SCMStorageConfig(conf).getScmId();
  }

  private void initializeOmStorage(OzoneConfiguration conf, OMStorage omStorage,
      String clusterId, String scmId) throws IOException {
    if (omStorage.getState() == INITIALIZED) {
      if (!clusterId.equals(omStorage.getClusterID())) {
        throw new IOException("Local Ozone OM cluster ID "
            + omStorage.getClusterID() + " does not match SCM cluster ID "
            + clusterId + ".");
      }
      return;
    }

    requireStorageFormatting("OM");
    omStorage.setClusterId(clusterId);
    omStorage.setOmId(UUID.randomUUID().toString());
    if (OzoneSecurityUtil.isSecurityEnabled(conf)) {
      OzoneManager.initializeSecurity(conf, omStorage, scmId);
    }
    omStorage.initialize();
  }

  private void requireStorageFormatting(String component) throws IOException {
    if (config.getFormatMode() == LocalOzoneClusterConfig.FormatMode.NEVER) {
      throw new IOException(component + " storage is not initialized. "
          + "Format mode NEVER requires existing SCM and OM storage.");
    }
  }

  private void startScm(OzoneConfiguration conf) throws Exception {
    // Assign the field before start() so a failed start can still be rolled
    // back by stopServices().
    scm = StorageContainerManager.createSCM(conf);
    scm.start();
  }

  private void startOm(OzoneConfiguration conf) throws Exception {
    om = OzoneManager.createOm(conf);
    om.start();
  }

  private static void initializeProcessGlobals(OzoneConfiguration conf) {
    // Initialize process-wide Hadoop UGI, Ratis Netty thread cap, and OpenTelemetry tracing once
    // on the main thread before spawning parallel service startup workers.
    configureLocalRatisNettyEventLoopThreads();
    UserGroupInformation.setConfiguration(conf);
    TracingUtil.installMdcContextStorage();
    TracingUtil.initTracing("OzoneLocal", conf);
  }

  private void startDatanodes(List<OzoneConfiguration> datanodeConfigurations,
      List<HddsDatanodeService> workerDatanodes) throws InterruptedException {
    for (OzoneConfiguration dnConf : datanodeConfigurations) {
      if (Thread.currentThread().isInterrupted() || closed) {
        throw new InterruptedException("Interrupted before starting local datanode.");
      }
      // Keep datanode ownership solely on the worker list until startDatanodesAsync completes.
      HddsDatanodeService datanode = new HddsDatanodeService(NO_ARGS);
      workerDatanodes.add(datanode);
      datanode.start(dnConf);
    }
  }

  private AsyncServiceStart<List<HddsDatanodeService>> startDatanodesAsync(
      List<OzoneConfiguration> datanodeConfigurations) {
    List<HddsDatanodeService> workerDatanodes = new CopyOnWriteArrayList<>();
    return AsyncServiceStart.launch("Datanodes", () -> {
      startDatanodes(datanodeConfigurations, workerDatanodes);
      return workerDatanodes;
    }, () -> stopDatanodeList(workerDatanodes));
  }

  private AsyncServiceStart<Gateway> startS3GatewayAsync(OzoneConfiguration conf, Duration startupTimeout) {
    configureLocalWeldThreadPool();
    LocalS3AuthVerifier localVerifier = createLocalS3AuthVerifier();
    LocalS3CorsPolicy localCorsPolicy = config.resolveS3CorsPolicy();
    Gateway gateway = new Gateway();
    // startEmbeddedForLocal(), not call(): OzoneLocal owns the shutdown hook and passes any
    // in-memory local SigV4 verifier without touching OzoneConfiguration.
    gateway.getCmd().parseArgs();
    long holdMillis = Math.max(1L, Math.min(TimeUnit.MILLISECONDS.convert(startupTimeout),
        TimeUnit.MINUTES.toMillis(5)));
    return AsyncServiceStart.launch("S3 Gateway", () -> {
      gateway.startEmbeddedForLocal(conf, localVerifier, () -> localS3TrafficReady,
          this::isLocalS3ClusterReady, s3BootstrapToken, holdMillis, localCorsPolicy);
      return gateway;
    }, () -> {
      gateway.releaseLocalStartupGate(false);
      gateway.stop();
    });
  }

  private boolean isLocalS3ClusterReady() {
    return localS3Ready && clusterReadinessBlocker(false) == null;
  }

  static void configureLocalRatisNettyEventLoopThreads() {
    setSystemPropertyIfUnset(RATIS_NETTY_EVENT_LOOP_THREADS_KEY, LOCAL_RATIS_NETTY_EVENT_LOOP_THREADS_DEFAULT);
  }

  static void configureLocalWeldThreadPool() {
    setSystemPropertyIfUnset(WELD_EXECUTOR_THREAD_POOL_TYPE_KEY, "FIXED_TIMEOUT");
    setSystemPropertyIfUnset(WELD_EXECUTOR_THREAD_POOL_SIZE_KEY, "2");
    setSystemPropertyIfUnset(WELD_EXECUTOR_THREAD_POOL_KEEP_ALIVE_KEY, "5");
  }

  private static void setSystemPropertyIfUnset(String key, String value) {
    if (System.getProperty(key) == null) {
      System.setProperty(key, value);
    }
  }

  private LocalS3AuthVerifier createLocalS3AuthVerifier() {
    if (!config.isS3gEnabled() || !config.isS3AuthEnabled()) {
      return null;
    }
    return new LocalS3AuthVerifier(config.getS3AccessKey(), config.getS3SecretKey(), config.getS3Region());
  }

  private void validateLocalS3AuthConfig(OzoneConfiguration conf) throws IOException {
    if (!config.isS3gEnabled()) {
      return;
    }
    LocalS3AuthVerifier verifier = createLocalS3AuthVerifier();
    if (verifier != null) {
      try {
        Gateway.validateLocalAuthConfiguration(conf, verifier);
      } catch (IllegalStateException ex) {
        throw new IOException(ex.getMessage() + " Pass --no-s3-auth or disable security.", ex);
      }
      if (config.isUsingDefaultS3SecretKey() && !isLoopbackHost(config.getS3BindHost())) {
        if (isLoopbackHost(config.getBindHost())) {
          LOG.warn("Local S3 Gateway is binding to non-loopback host '{}' with the public default secret key. "
              + "Set --secret-key-file (or {}) for non-loopback bindings (internal OM/SCM RPC services remain bound "
              + "to '{}').",
              config.getS3BindHost(), OzoneLocal.ENV_SECRET_KEY, config.getBindHost());
        } else {
          LOG.warn("Local S3 Gateway is binding to non-loopback host '{}' with the public default secret key. "
              + "Set --secret-key-file (or {}) for non-loopback bindings, and note that ozone local runs without "
              + "Ozone security so internal OM/SCM RPC services remain unauthenticated.",
              config.getS3BindHost(), OzoneLocal.ENV_SECRET_KEY);
        }
      }
    } else {
      if (!isLoopbackHost(config.getS3BindHost())) {
        LOG.warn("Local S3 Gateway is binding to non-loopback host '{}' with local S3 authentication disabled "
            + "(--no-s3-auth) and Ozone security disabled; do not expose this runtime to untrusted networks.",
            config.getS3BindHost());
      }
      if (config.hasExplicitS3Credentials() && OzoneSecurityUtil.isSecurityEnabled(conf)) {
        throw new IOException(
            "Explicit local S3 credentials cannot be combined with ozone.security.enabled=true.");
      }
    }
  }

  private static boolean isWildcardHost(String host) {
    String normalized = stripBrackets(host);
    return LocalOzoneClusterConfig.WILDCARD_HOST.equals(normalized) || "::".equals(normalized);
  }

  private static boolean isLoopbackHost(String host) {
    if (host == null || host.isEmpty()) {
      return false;
    }
    String normalized = stripBrackets(host);
    if (isWildcardHost(normalized)) {
      return false;
    }
    try {
      return InetAddress.getByName(normalized).isLoopbackAddress();
    } catch (IOException ex) {
      return false;
    }
  }

  /**
   * Runs a blocking in-JVM service startup under {@code timeout}, so the launcher fails fast and
   * rolls back instead of hanging if a startup ever blocks. {@code startupCleanup} is the only
   * stopper for an attempt that did not finish: a startup that ignores the interrupt keeps running
   * after {@code stopServices()} has rolled back, so on a timeout or an interrupt the cleanup is
   * queued behind it on the same single thread rather than run here. The caller assigns its field
   * only after this returns, so a failed attempt is never reachable from the rollback.
   */
  static <V> V executeWithinStartupTimeout(String serviceName, Callable<V> startup,
      AutoCloseable startupCleanup, Duration timeout) throws Exception {
    return executeWithinStartupTimeout(serviceName, startup, startupCleanup, timeout, timeout);
  }

  static <V> V executeWithinStartupTimeout(String serviceName, Callable<V> startup,
      AutoCloseable startupCleanup, Duration timeout, Duration reportedTimeout) throws Exception {
    if (timeout.isZero() || timeout.isNegative()) {
      throw new IOException("Local " + serviceName + " did not start within " + reportedTimeout + ".");
    }
    return AsyncServiceStart.launch(serviceName, startup, startupCleanup).await(timeout, reportedTimeout);
  }

  /**
   * Runs an in-JVM service startup task on a single daemon worker so independent services can
   * overlap during boot while preserving deterministic rollback cleanup on failure or timeout.
   */
  static final class AsyncServiceStart<V> {

    private static final long ROLLBACK_CLEANUP_WAIT_SECONDS = 5L;

    private final String serviceName;
    private final ExecutorService executor;
    private final Future<V> future;
    private final AutoCloseable startupCleanup;
    private boolean finished;

    private AsyncServiceStart(String serviceName, Callable<V> startup, AutoCloseable startupCleanup) {
      this.serviceName = serviceName;
      this.startupCleanup = startupCleanup;
      this.executor = Executors.newSingleThreadExecutor(runnable -> {
        Thread thread = new Thread(runnable, "local-startup-" + serviceName);
        thread.setDaemon(true);
        return thread;
      });
      this.future = executor.submit(startup);
    }

    static <V> AsyncServiceStart<V> launch(String serviceName, Callable<V> startup, AutoCloseable startupCleanup) {
      return new AsyncServiceStart<>(serviceName, startup, startupCleanup);
    }

    V await(Duration timeout, Duration reportedTimeout) throws Exception {
      Future<?> cleanupFuture = null;
      boolean restoreInterrupt = false;
      try {
        if (timeout.isZero() || timeout.isNegative()) {
          future.cancel(true);
          cleanupFuture = queueCleanup();
          throw new IOException("Local " + serviceName + " did not start within " + reportedTimeout + ".");
        }
        // Saturate instead of overflowing Duration#toMillis() on huge timeouts.
        long timeoutNanos = TimeUnit.NANOSECONDS.convert(timeout);
        return future.get(timeoutNanos, TimeUnit.NANOSECONDS);
      } catch (TimeoutException ex) {
        future.cancel(true);
        cleanupFuture = queueCleanup();
        throw new IOException("Local " + serviceName + " did not start within " + reportedTimeout + ".", ex);
      } catch (InterruptedException ex) {
        future.cancel(true);
        cleanupFuture = queueCleanup();
        restoreInterrupt = true;
        throw ex;
      } catch (ExecutionException ex) {
        cleanupFuture = queueCleanup();
        Throwable cause = ex.getCause();
        if (cause instanceof Error) {
          throw (Error) cause;
        }
        throw cause instanceof Exception ? (Exception) cause : ex;
      } finally {
        finished = true;
        // shutdown(), not shutdownNow(): the timeout/cancel path queues cleanup, which shutdownNow()
        // would discard. The worker is a daemon thread, so it cannot keep the JVM alive.
        executor.shutdown();
        if (cleanupFuture != null) {
          awaitCleanup(cleanupFuture);
        }
        if (restoreInterrupt) {
          Thread.currentThread().interrupt();
        }
      }
    }

    void cancelAndCleanup() {
      if (finished) {
        return;
      }
      finished = true;
      future.cancel(true);
      Future<?> cleanupFuture = queueCleanup();
      executor.shutdown();
      awaitCleanup(cleanupFuture);
    }

    private void awaitCleanup(Future<?> cleanupFuture) {
      try {
        cleanupFuture.get(ROLLBACK_CLEANUP_WAIT_SECONDS, TimeUnit.SECONDS);
      } catch (InterruptedException ex) {
        Thread.currentThread().interrupt();
      } catch (TimeoutException | ExecutionException ignored) {
        // Cleanup remains queued behind the startup task on the daemon worker.
      }
    }

    private Future<?> queueCleanup() {
      return executor.submit(() -> IOUtils.close(LOG, startupCleanup));
    }
  }

  private void startRecon(OzoneConfiguration conf, Duration timeout, Duration totalTimeout) throws Exception {
    LocalReconController controller = reconController;
    if (controller == null) {
      controller = reconControllerFactory.get();
      reconController = controller;
    }
    controller.start(conf, timeout, totalTimeout);
  }

  private void waitForScmLeader(Duration timeout, Duration totalTimeout) throws Exception {
    waitForReadiness(() -> scm.checkLeader() ? null : "SCM has no Ratis leader yet", "SCM", timeout, totalTimeout);
  }

  private void waitForClusterReadiness(Duration timeout, Duration totalTimeout) throws Exception {
    waitForReadiness(this::clusterReadinessBlocker, "Ozone cluster", timeout, totalTimeout);
  }

  private void waitForS3GatewayReadiness(Duration timeout, Duration totalTimeout) throws Exception {
    if (s3Gateway == null || s3Gateway.isWebAdminReady()) {
      return;
    }
    waitForReadiness(
        () -> s3Gateway.isWebAdminReady() ? null : "S3 Gateway readiness probe has not succeeded yet",
        "S3 Gateway", timeout, totalTimeout);
  }

  private void verifyS3GatewayReachable(long startupStartNanos, Duration startupTimeout) throws IOException {
    InetSocketAddress s3Address = getS3gBoundAddress();
    if (s3Address == null || s3Address.getPort() <= 0) {
      throw new IOException("Local S3 Gateway did not bind an HTTP listener.");
    }
    Duration remaining = remainingTimeout(startupStartNanos, startupTimeout);
    if (remaining.isZero() || remaining.isNegative()) {
      throw new IOException("Timed out after " + startupTimeout
          + " before verifying local S3 Gateway reachability.");
    }
    bucketProvisioner.verifyS3GatewayReachable(s3Address, getS3DisplayHost(), remaining);
  }

  void provisionInitialBuckets(long startupStartNanos, Duration startupTimeout) throws IOException {
    List<LocalOzoneClusterConfig.BucketSpec> buckets = config.getBucketSpecs();
    if (buckets.isEmpty()) {
      return;
    }
    InetSocketAddress s3Address = getS3gBoundAddress();
    if (s3Address == null || s3Address.getPort() <= 0) {
      throw new IOException("Cannot provision S3 buckets because the local S3 Gateway is not bound.");
    }
    String s3Host = getS3DisplayHost();
    for (LocalOzoneClusterConfig.BucketSpec bucket : buckets) {
      Duration remaining = remainingTimeout(startupStartNanos, startupTimeout);
      if (remaining.isZero() || remaining.isNegative()) {
        throw new IOException("Timed out after " + startupTimeout
            + " before provisioning S3 bucket '" + bucket.getName() + "'.");
      }
      bucketProvisioner.ensureBucket(s3Address, s3Host, bucket, remaining);
      verifyProvisionedBucketLayout(bucket);
    }
  }

  private void verifyProvisionedBucketLayout(LocalOzoneClusterConfig.BucketSpec bucket) throws IOException {
    if (om == null || bucket.getLayout() == LocalOzoneClusterConfig.BucketLayoutMode.DEFAULT) {
      return;
    }
    BucketLayout expected = bucket.getLayout() == LocalOzoneClusterConfig.BucketLayoutMode.FSO
        ? BucketLayout.FILE_SYSTEM_OPTIMIZED : BucketLayout.OBJECT_STORE;
    BucketLayout actual = getS3BucketLayout(bucket.getName());
    if (actual != expected) {
      throw new IOException("S3 bucket '" + bucket.getName() + "' has layout " + actual
          + ", which does not match requested --bucket layout '"
          + bucket.getLayout().name().toLowerCase(Locale.ROOT) + "' (" + expected + ").");
    }
  }

  static Duration remainingTimeout(long startNanos, Duration totalTimeout) {
    Duration elapsed = Duration.ofNanos(Math.max(0L, System.nanoTime() - startNanos));
    Duration remaining = totalTimeout.minus(elapsed);
    return remaining.isNegative() ? Duration.ZERO : remaining;
  }

  /** {@code blocker} returns why {@code subject} is not ready yet, or null once it is. */
  static void waitForReadiness(Supplier<String> blocker, String subject, Duration timeout)
      throws InterruptedException, TimeoutException {
    waitForReadiness(blocker, subject, timeout, timeout);
  }

  static void waitForReadiness(Supplier<String> blocker, String subject, Duration timeout, Duration reportedTimeout)
      throws InterruptedException, TimeoutException {
    waitForReadiness(includeDetails -> blocker.get(), subject, timeout, reportedTimeout);
  }

  static void waitForReadiness(Function<Boolean, String> blocker, String subject, Duration timeout,
      Duration reportedTimeout) throws InterruptedException, TimeoutException {
    long startNanos = System.nanoTime();
    long nextLogNanos = startNanos + READINESS_LOG_INTERVAL_NANOS;
    while (true) {
      String reason = blocker.apply(false);
      if (reason == null) {
        if (timeout.isNegative() || (timeout.isZero() && !reportedTimeout.isZero())) {
          throw new TimeoutException("Timed out waiting " + reportedTimeout + " for the local " + subject
              + " to become ready.");
        }
        return;
      }
      long now = System.nanoTime();
      Duration elapsed = Duration.ofNanos(Math.max(0L, now - startNanos));
      // Compared as a Duration because timeout.toNanos() overflows for very long timeouts.
      if (elapsed.compareTo(timeout) >= 0) {
        String detailedReason = blocker.apply(true);
        if (detailedReason == null) {
          if (timeout.isNegative() || (timeout.isZero() && !reportedTimeout.isZero())) {
            throw new TimeoutException("Timed out waiting " + reportedTimeout + " for the local " + subject
                + " to become ready.");
          }
          return;
        }
        throw new TimeoutException("Timed out waiting " + reportedTimeout + " for the local " + subject
            + " to become ready: " + detailedReason + ".");
      }
      if (now >= nextLogNanos) {
        String detailedReason = blocker.apply(true);
        if (detailedReason == null) {
          return;
        }
        LOG.info("Waiting for the local {} to become ready: {}.", subject, detailedReason);
        nextLogNanos = now + READINESS_LOG_INTERVAL_NANOS;
      }
      long remainingMillis = TimeUnit.MILLISECONDS.convert(timeout.minus(elapsed));
      Thread.sleep(Math.min(READINESS_POLL_INTERVAL_MILLIS, Math.max(1L, remainingMillis)));
    }
  }

  private String clusterReadinessBlocker(boolean includeSafeModeDetails) {
    StorageContainerManager currentScm = scm;
    OzoneManager currentOm = om;
    if (currentScm == null || !currentScm.checkLeader()) {
      return "SCM has no Ratis leader yet";
    }
    if (currentOm == null || !currentOm.isLeaderReady()) {
      return "OM is not leader-ready yet";
    }
    int healthy = currentScm.getScmNodeManager().getNodeCount(NodeStatus.inServiceHealthy());
    if (healthy < config.getDatanodes()) {
      return "only " + healthy + " of " + config.getDatanodes()
          + " datanodes are registered and healthy with SCM";
    }
    // SCM refuses block allocation until both SafeModeManager and SCMContext leave safe mode.
    if (currentScm.isInSafeMode() || currentScm.getScmContext().isInSafeMode()) {
      return includeSafeModeDetails
          ? "SCM is still in safe mode (" + formatSafeModeRuleBlocker(currentScm.getRuleStatus()) + ")"
          : "SCM is still in safe mode";
    }
    return null;
  }

  static String formatSafeModeRuleBlocker(List<SafeModeRuleStatusProto> rules) {
    if (rules.isEmpty()) {
      return "safe-mode rule status is not available yet";
    }
    String unmetRules = joinSafeModeRules(rules.stream().filter(rule -> !rule.getValidate()));
    return unmetRules.isEmpty()
        ? "all rules currently report satisfied: " + joinSafeModeRules(rules.stream())
        : unmetRules;
  }

  private static String joinSafeModeRules(Stream<SafeModeRuleStatusProto> rules) {
    return rules.map(rule -> rule.getRuleName() + ": " + rule.getStatusText())
        .collect(Collectors.joining("; "));
  }

  private void enableSameJvmMetricsMode() {
    if (!metricsMiniClusterModeEnabled) {
      previousMetricsMiniClusterMode = DefaultMetricsSystem.inMiniClusterMode();
      DefaultMetricsSystem.setMiniClusterMode(true);
      metricsMiniClusterModeEnabled = true;
    }
  }

  private void restoreSameJvmMetricsMode() {
    if (metricsMiniClusterModeEnabled) {
      DefaultMetricsSystem.setMiniClusterMode(previousMetricsMiniClusterMode);
      metricsMiniClusterModeEnabled = false;
    }
  }

  private void requireSupportedDatanodeCount() throws IOException {
    int datanodeCount = config.getDatanodes();
    if (datanodeCount < 1) {
      throw new IOException("Datanode count " + datanodeCount + " is below the local minimum of 1.");
    }
    if (datanodeCount > MAX_DATANODES) {
      throw new IOException("Datanode count " + datanodeCount
          + " exceeds the local maximum of " + MAX_DATANODES
          + "; each datanode reserves " + DATANODE_PORT_KEY_SUFFIXES.length
          + " local ports.");
    }
  }

  private void validateBuckets() throws IOException {
    List<LocalOzoneClusterConfig.BucketSpec> buckets = config.getBucketSpecs();
    if (buckets.isEmpty()) {
      return;
    }
    if (!config.isS3gEnabled()) {
      throw new IOException("Initial --bucket provisioning requires S3 Gateway to be enabled.");
    }
    for (LocalOzoneClusterConfig.BucketSpec bucket : buckets) {
      if (bucket.getName().isEmpty()) {
        throw new IOException("Initial --bucket name must not be empty.");
      }
      OmUtils.validateBucketName(bucket.getName(), true);
    }
  }

  private void validateCorsConfig() throws IOException {
    if (config.getCorsMode() == LocalOzoneClusterConfig.CorsMode.EXPLICIT && !config.isS3gEnabled()) {
      throw new IOException("Explicit --cors-origin requires S3 Gateway to be enabled.");
    }
  }

  private void validateEndpointFile() throws IOException {
    Path endpointFile = config.getEndpointFile();
    if (endpointFile == null) {
      return;
    }
    validateEndpointFilePath(endpointFile, config.getDataDir());
  }

  static void validateEndpointFilePath(Path endpointFile, Path dataDir) throws IOException {
    String raw = endpointFile.toString();
    if (raw.indexOf('\n') >= 0 || raw.indexOf('\r') >= 0 || raw.indexOf('\0') >= 0) {
      throw new IOException("Endpoint file path must not contain control characters.");
    }
    if (Files.isSymbolicLink(endpointFile)) {
      throw new IOException("Endpoint file path " + endpointFile + " must not be a symbolic link.");
    }
    if (Files.exists(endpointFile, LinkOption.NOFOLLOW_LINKS) && Files.isDirectory(endpointFile)) {
      throw new IOException("Endpoint file path " + endpointFile + " is a directory.");
    }
    for (Path ancestor = endpointFile.getParent(); ancestor != null; ancestor = ancestor.getParent()) {
      if (Files.isSymbolicLink(ancestor) && !Files.exists(ancestor)) {
        throw new IOException("Endpoint file path " + endpointFile
            + " traverses a dangling symbolic link " + ancestor + ".");
      }
      if (Files.exists(ancestor, LinkOption.NOFOLLOW_LINKS)) {
        if (!Files.isDirectory(ancestor)) {
          throw new IOException("Ancestor path " + ancestor + " for endpoint file " + endpointFile
              + " is not a directory.");
        }
        break;
      }
    }
    Path normalizedEndpoint = endpointFile.toAbsolutePath().normalize();
    Path normalizedDataDir = dataDir.toAbsolutePath().normalize();
    if (normalizedEndpoint.startsWith(normalizedDataDir)
        || resolveDeepestExisting(normalizedEndpoint).startsWith(resolveDeepestExisting(normalizedDataDir))) {
      throw new IOException("Endpoint file path " + endpointFile
          + " must not be inside the local Ozone data dir " + dataDir + ".");
    }
  }

  private static Path resolveDeepestExisting(Path path) throws IOException {
    Path normalized = path.toAbsolutePath().normalize();
    List<Path> missingSuffix = new ArrayList<>();
    Path current = normalized;
    while (current != null && !Files.exists(current, LinkOption.NOFOLLOW_LINKS)) {
      Path fileName = current.getFileName();
      if (fileName != null) {
        missingSuffix.add(fileName);
      }
      current = current.getParent();
    }
    if (current == null) {
      return normalized;
    }
    if (Files.isSymbolicLink(current) && !Files.exists(current)) {
      throw new IOException("Path " + path + " traverses a dangling symbolic link " + current + ".");
    }
    Path resolved = current.toRealPath();
    for (int i = missingSuffix.size() - 1; i >= 0; i--) {
      resolved = resolved.resolve(missingSuffix.get(i));
    }
    return resolved;
  }

  private static void validateFirstElectionTimeouts(OzoneConfiguration conf) throws IOException {
    long scmBaseMs = parseHadoopDurationMs(conf, OZONE_SCM_HA_RATIS_SERVER_RPC_FIRST_ELECTION_TIMEOUT, "1s");
    long scmMinMs = conf.get(SCM_FIRST_ELECTION_TIMEOUT_MIN_KEY) != null
        ? parseRatisDurationMs(conf, SCM_FIRST_ELECTION_TIMEOUT_MIN_KEY) : scmBaseMs;
    long scmMaxMs = conf.get(SCM_FIRST_ELECTION_TIMEOUT_MAX_KEY) != null
        ? parseRatisDurationMs(conf, SCM_FIRST_ELECTION_TIMEOUT_MAX_KEY) : scmBaseMs + 200L;
    validateElectionTimeoutRange("SCM", scmMinMs, scmMaxMs,
        SCM_FIRST_ELECTION_TIMEOUT_MIN_KEY, SCM_FIRST_ELECTION_TIMEOUT_MAX_KEY);

    long omTimeoutMinMs = conf.get(OM_RATIS_TIMEOUT_MIN_KEY) != null
        ? parseRatisDurationMs(conf, OM_RATIS_TIMEOUT_MIN_KEY)
        : TimeUnit.SECONDS.toMillis(LOCAL_RATIS_RPC_TIMEOUT_SECONDS);
    long omTimeoutMaxMs = conf.get(OM_RATIS_TIMEOUT_MAX_KEY) != null
        ? parseRatisDurationMs(conf, OM_RATIS_TIMEOUT_MAX_KEY)
        : omTimeoutMinMs + 200L;
    long omMinMs = conf.get(OM_FIRST_ELECTION_TIMEOUT_MIN_KEY) != null
        ? parseRatisDurationMs(conf, OM_FIRST_ELECTION_TIMEOUT_MIN_KEY) : omTimeoutMinMs;
    long omMaxMs = conf.get(OM_FIRST_ELECTION_TIMEOUT_MAX_KEY) != null
        ? parseRatisDurationMs(conf, OM_FIRST_ELECTION_TIMEOUT_MAX_KEY) : omTimeoutMaxMs;
    validateElectionTimeoutRange("OM", omMinMs, omMaxMs,
        OM_FIRST_ELECTION_TIMEOUT_MIN_KEY, OM_FIRST_ELECTION_TIMEOUT_MAX_KEY);
  }

  private static void validateElectionTimeoutRange(String service, long minMs, long maxMs,
      String minKey, String maxKey) throws IOException {
    if (minMs < 0 || maxMs < 0 || minMs > maxMs) {
      throw new IOException("Invalid " + service + " Ratis first-election timeout range: min (" + minMs
          + "ms) exceeds max (" + maxMs + "ms). Set both " + minKey + " and " + maxKey
          + " with min <= max.");
    }
  }

  private static long parseHadoopDurationMs(OzoneConfiguration conf, String key, String defaultValue)
      throws IOException {
    try {
      return conf.getTimeDuration(key, defaultValue, TimeUnit.MILLISECONDS);
    } catch (RuntimeException ex) {
      throw new IOException("Invalid duration for " + key + ": " + conf.get(key), ex);
    }
  }

  private static long parseRatisDurationMs(OzoneConfiguration conf, String key) throws IOException {
    String raw = conf.get(key);
    try {
      return TimeDuration.valueOf(raw.trim(), TimeUnit.MILLISECONDS).toLong(TimeUnit.MILLISECONDS);
    } catch (RuntimeException ex) {
      throw new IOException("Invalid Ratis duration for " + key + ": " + raw, ex);
    }
  }

  private void validateStorageLayout() throws IOException {
    Path dataDir = config.getDataDir();
    if (Files.exists(dataDir) && !Files.isDirectory(dataDir)) {
      throw new IOException("Local Ozone data dir " + dataDir
          + " is not a directory.");
    }
    if (config.getFormatMode() == LocalOzoneClusterConfig.FormatMode.NEVER) {
      requireExistingLayout();
    }
  }

  private static void validateStorageSizingConfig(OzoneConfiguration conf) throws IOException {
    long containerBytes = parseStorageSizeBytes(conf, OZONE_SCM_CONTAINER_SIZE, OZONE_SCM_CONTAINER_SIZE_DEFAULT);
    long blockBytes = parseStorageSizeBytes(conf, OZONE_SCM_BLOCK_SIZE, OZONE_SCM_BLOCK_SIZE_DEFAULT);
    if (containerBytes <= 0) {
      throw new IOException(OZONE_SCM_CONTAINER_SIZE + " must be positive.");
    }
    if (blockBytes <= 0) {
      throw new IOException(OZONE_SCM_BLOCK_SIZE + " must be positive.");
    }
    if (blockBytes > containerBytes) {
      throw new IOException(OZONE_SCM_BLOCK_SIZE + " (" + formatMiB(blockBytes) + ") exceeds "
          + OZONE_SCM_CONTAINER_SIZE + " (" + formatMiB(containerBytes)
          + "). Increase " + OZONE_SCM_CONTAINER_SIZE + " or lower " + OZONE_SCM_BLOCK_SIZE + ".");
    }
    validateClientStreamBufferConfig(conf);
  }

  private static void validateClientStreamBufferConfig(OzoneConfiguration conf) throws IOException {
    long bufferSize = parseStorageSizeBytes(conf, CLIENT_STREAM_BUFFER_SIZE_KEY, CLIENT_STREAM_BUFFER_SIZE_DEFAULT);
    long flushSize =
        parseStorageSizeBytes(conf, CLIENT_STREAM_BUFFER_FLUSH_SIZE_KEY, CLIENT_STREAM_BUFFER_FLUSH_SIZE_DEFAULT);
    long maxSize =
        parseStorageSizeBytes(conf, CLIENT_STREAM_BUFFER_MAX_SIZE_KEY, CLIENT_STREAM_BUFFER_MAX_SIZE_DEFAULT);
    long increment =
        parseStorageSizeBytes(conf, CLIENT_STREAM_BUFFER_INCREMENT_KEY, CLIENT_STREAM_BUFFER_INCREMENT_DEFAULT);
    if (bufferSize <= 0) {
      throw new IOException(CLIENT_STREAM_BUFFER_SIZE_KEY + " must be positive.");
    }
    if (flushSize <= 0) {
      throw new IOException(CLIENT_STREAM_BUFFER_FLUSH_SIZE_KEY + " must be positive.");
    }
    if (maxSize <= 0) {
      throw new IOException(CLIENT_STREAM_BUFFER_MAX_SIZE_KEY + " must be positive.");
    }
    if (increment < 0 || increment >= bufferSize) {
      throw new IOException(CLIENT_STREAM_BUFFER_INCREMENT_KEY + " (" + increment
          + " bytes) must be non-negative and smaller than "
          + CLIENT_STREAM_BUFFER_SIZE_KEY + " (" + bufferSize + " bytes).");
    }
    if (flushSize % bufferSize != 0) {
      throw new IOException(CLIENT_STREAM_BUFFER_FLUSH_SIZE_KEY + " (" + flushSize
          + " bytes) must be a multiple of " + CLIENT_STREAM_BUFFER_SIZE_KEY + " (" + bufferSize + " bytes).");
    }
    if (maxSize % flushSize != 0) {
      throw new IOException(CLIENT_STREAM_BUFFER_MAX_SIZE_KEY + " (" + maxSize
          + " bytes) must be a multiple of " + CLIENT_STREAM_BUFFER_FLUSH_SIZE_KEY + " (" + flushSize + " bytes).");
    }
  }

  private static long parseStorageSizeBytes(OzoneConfiguration conf, String key, String defaultValue)
      throws IOException {
    try {
      return (long) conf.getStorageSize(key, defaultValue, StorageUnit.BYTES);
    } catch (RuntimeException ex) {
      throw new IOException("Invalid storage size for " + key + ": " + conf.get(key), ex);
    }
  }

  private static void validateAvailableDiskSpace(Path dataDir, OzoneConfiguration conf,
      LocalOzoneClusterConfig.FormatMode formatMode) throws IOException {
    long totalSpace;
    long usableSpace;
    try {
      FileStore store = Files.getFileStore(dataDir);
      totalSpace = store.getTotalSpace();
      usableSpace = store.getUsableSpace();
    } catch (IOException ex) {
      LOG.debug("Skipping free-space check for {}: {}", dataDir, ex.getMessage());
      return;
    }
    boolean initialized = formatMode != LocalOzoneClusterConfig.FormatMode.ALWAYS
        && new SCMStorageConfig(conf).getState() == INITIALIZED;
    long effectiveUsable = usableSpace;
    if (formatMode == LocalOzoneClusterConfig.FormatMode.ALWAYS) {
      effectiveUsable = saturatingAdd(usableSpace, directoryBytes(dataDir));
    }
    validateAvailableDiskSpace(dataDir, conf, totalSpace, effectiveUsable, initialized);
  }

  static void validateAvailableDiskSpace(Path dataDir, OzoneConfiguration conf,
      long totalSpaceBytes, long usableSpaceBytes) throws IOException {
    validateAvailableDiskSpace(dataDir, conf, totalSpaceBytes, usableSpaceBytes, false);
  }

  static void validateAvailableDiskSpace(Path dataDir, OzoneConfiguration conf,
      long totalSpaceBytes, long usableSpaceBytes, boolean alreadyInitialized) throws IOException {
    if (totalSpaceBytes <= 0) {
      return;
    }
    long containerBytes = parseStorageSizeBytes(conf, OZONE_SCM_CONTAINER_SIZE, OZONE_SCM_CONTAINER_SIZE_DEFAULT);
    long minFreeBytes = conf.getObject(DatanodeConfiguration.class).getMinFreeSpace(totalSpaceBytes);
    long requiredBytes = saturatingAdd(containerBytes, minFreeBytes);
    if (usableSpaceBytes <= requiredBytes) {
      String message = "Insufficient free disk space in " + dataDir
          + ": available " + formatMiB(usableSpaceBytes)
          + ", need more than " + formatMiB(requiredBytes)
          + " (" + OZONE_SCM_CONTAINER_SIZE + " + datanode min free space). "
          + "Free disk space or lower those settings.";
      if (alreadyInitialized) {
        LOG.warn("{} Allowing restart of initialized cluster for reads and deletes.", message);
        return;
      }
      throw new IOException(message);
    }
  }

  private static long saturatingAdd(long a, long b) {
    try {
      return Math.addExact(a, b);
    } catch (ArithmeticException overflow) {
      return Long.MAX_VALUE;
    }
  }

  private static long directoryBytes(Path directory) {
    if (!Files.exists(directory)) {
      return 0L;
    }
    try (Stream<Path> paths = Files.walk(directory)) {
      return paths.filter(path -> Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS))
          .mapToLong(path -> {
            try {
              return Files.size(path);
            } catch (IOException ignored) {
              return 0L;
            }
          }).reduce(0L, LocalOzoneCluster::saturatingAdd);
    } catch (IOException ignored) {
      return 0L;
    }
  }

  private static String formatMiB(long bytes) {
    return (bytes / (1024L * 1024L)) + " MiB";
  }

  private void prepareStorageLayout() throws IOException {
    switch (config.getFormatMode()) {
    case ALWAYS:
      LOG.info("Clearing local Ozone data dir {} (format mode ALWAYS).", config.getDataDir());
      clearDirectoryExcept(config.getDataDir(), lockFile());
      createBaseLayout();
      break;
    case NEVER:
      // validateStorageLayout() already required the existing layout.
      break;
    case IF_NEEDED:
      createBaseLayout();
      break;
    default:
      throw new IOException("Unsupported format mode "
          + config.getFormatMode() + ".");
    }
  }

  private void acquireDataDirLock() throws IOException {
    if (dataDirLock != null) {
      return;
    }
    Files.createDirectories(config.getDataDir());
    Path canonicalDir = config.getDataDir().toRealPath();
    long currentPid = ProcessHandle.current().pid();
    Long existingPid = ACTIVE_DATA_DIR_LOCKS.putIfAbsent(canonicalDir, currentPid);
    if (existingPid != null) {
      throw new IOException("Local Ozone data dir " + config.getDataDir()
          + " is already in use (PID " + existingPid + ").");
    }
    Path lockPath = lockFile();
    FileChannel channel = null;
    FileLock lock = null;
    try {
      channel = FileChannel.open(lockPath,
          StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
      try {
        lock = channel.tryLock();
      } catch (OverlappingFileLockException ex) {
        lock = null;
      }
      if (lock == null) {
        String owner = readLockOwner(lockPath);
        throw new IOException("Local Ozone data dir " + config.getDataDir()
            + " is already in use" + (owner.isEmpty() ? "." : " (PID " + owner + ")."));
      }
      channel.truncate(0);
      byte[] pidBytes = (currentPid + System.lineSeparator()).getBytes(StandardCharsets.UTF_8);
      ByteBuffer buffer = ByteBuffer.wrap(pidBytes);
      while (buffer.hasRemaining()) {
        channel.write(buffer);
      }
      channel.force(true);
      lockedCanonicalDir = canonicalDir;
      dataDirLockChannel = channel;
      dataDirLock = lock;
    } catch (IOException | RuntimeException ex) {
      IOUtils.closeQuietly(lock, channel);
      ACTIVE_DATA_DIR_LOCKS.remove(canonicalDir, currentPid);
      throw ex;
    }
  }

  private void releaseDataDirLock() {
    FileLock lock = dataDirLock;
    FileChannel channel = dataDirLockChannel;
    Path canonicalDir = lockedCanonicalDir;
    dataDirLock = null;
    dataDirLockChannel = null;
    lockedCanonicalDir = null;
    IOUtils.close(LOG, lock, channel);
    if (canonicalDir != null) {
      ACTIVE_DATA_DIR_LOCKS.remove(canonicalDir);
    }
  }

  private static String readLockOwner(Path lockPath) {
    try {
      return Files.readString(lockPath, StandardCharsets.UTF_8).trim();
    } catch (IOException ignored) {
      return "";
    }
  }

  private void createServiceDirectories() throws IOException {
    Path dataDir = config.getDataDir();
    Files.createDirectories(dataDir.resolve(SCM_DIR_NAME).resolve(DATA_DIR_NAME));
    Files.createDirectories(dataDir.resolve(OM_DIR_NAME).resolve(DATA_DIR_NAME));
    for (int index = 0; index < config.getDatanodes(); index++) {
      Path datanodeDir = dataDir.resolve(DATANODE_DIR_PREFIX + index);
      Files.createDirectories(datanodeDir.resolve(OZONE_METADATA_DIR_NAME));
      Files.createDirectories(datanodeDir.resolve(DATA_DIR_NAME));
    }
    if (config.isReconEnabled()) {
      Files.createDirectories(dataDir.resolve(RECON_DIR_NAME));
    }
  }

  private void createBaseLayout() throws IOException {
    Files.createDirectories(config.getDataDir());
    Files.createDirectories(metadataDir());
  }

  /**
   * {@link LocalOzoneClusterConfig.FormatMode#NEVER} is a strict reuse mode:
   * the command must not initialize missing local state on behalf of the user.
   */
  private void requireExistingLayout() throws IOException {
    Path dataDir = config.getDataDir();
    if (!Files.exists(dataDir)) {
      throw new IOException("Local Ozone data dir " + dataDir
          + " does not exist.");
    }
    if (!Files.isDirectory(metadataDir())) {
      throw new IOException("Local Ozone metadata dir " + metadataDir()
          + " does not exist.");
    }
    if (!Files.isRegularFile(portStateFile())) {
      throw new IOException("Local Ozone port state file " + portStateFile()
          + " does not exist.");
    }
  }

  private PersistedPortState loadPersistedPortState() throws IOException {
    if (config.getFormatMode() == LocalOzoneClusterConfig.FormatMode.ALWAYS) {
      // Format mode ALWAYS deletes the data dir in prepareStorageLayout(), so the persisted ports would be stale.
      return PersistedPortState.empty(portStateFile());
    }
    PersistedPortState persistedPorts =
        PersistedPortState.load(portStateFile());
    if (config.getFormatMode() == LocalOzoneClusterConfig.FormatMode.NEVER) {
      persistedPorts.requireKeys(requiredPersistedPortKeys());
    }
    return persistedPorts;
  }

  private String[] requiredPersistedPortKeys() {
    List<String> keys =
        new ArrayList<>(Arrays.asList(REQUIRED_PERSISTED_PORT_KEYS));
    if (config.isS3gEnabled()) {
      keys.add(S3G_HTTP_PORT_KEY);
      keys.add(S3G_WEBADMIN_HTTP_PORT_KEY);
    }
    if (config.isReconEnabled()) {
      keys.add(RECON_HTTP_PORT_KEY);
      keys.add(RECON_HTTPS_PORT_KEY);
      keys.add(RECON_DATANODE_PORT_KEY);
    }
    for (int index = 0; index < config.getDatanodes(); index++) {
      for (String suffix : DATANODE_PORT_KEY_SUFFIXES) {
        keys.add(datanodePortKey(index, suffix));
      }
    }
    return keys.toArray(new String[0]);
  }

  private int reservePort(PortAllocator allocator,
      PersistedPortState persistedPorts, String key, int configuredPort)
      throws IOException {
    int preferredPort = configuredPort > 0 ? configuredPort
        : persistedPorts.get(key);
    int port = allocator.reserve(preferredPort);
    persistedPorts.set(key, port);
    return port;
  }

  private int reserveDatanodePort(PortAllocator allocator,
      PersistedPortState persistedPorts, int index, String suffix)
      throws IOException {
    return reservePort(allocator, persistedPorts,
        datanodePortKey(index, suffix), 0);
  }

  /**
   * Shares the primary datanode Ratis port across IPC, admin, and server so Ratis binds a single gRPC listener,
   * while still honoring distinct persisted ports from previously formatted data directories.
   */
  private int reserveSharedDatanodeRatisPort(PortAllocator allocator,
      PersistedPortState persistedPorts, int index, String suffix, int primaryPort)
      throws IOException {
    String key = datanodePortKey(index, suffix);
    int persisted = persistedPorts.get(key);
    if (persisted == 0 || persisted == primaryPort) {
      persistedPorts.set(key, primaryPort);
      return primaryPort;
    }
    int port = allocator.reserve(persisted);
    persistedPorts.set(key, port);
    return port;
  }

  private static String datanodePortKey(int index, String suffix) {
    return DATANODE_PORT_KEY_PREFIX + index + "." + suffix;
  }

  private Path metadataDir() {
    return config.getDataDir().resolve(METADATA_DIR_NAME);
  }

  private Path portStateFile() {
    return config.getDataDir().resolve(PORTS_STATE_FILE_NAME);
  }

  private Path lockFile() {
    return config.getDataDir().resolve(LOCK_FILE_NAME);
  }

  private static String address(String host, int port) {
    return HddsUtils.getHostPortString(host, port);
  }

  private static String initializedClusterId(Storage storage) {
    return storage.getState() == INITIALIZED ? storage.getClusterID() : null;
  }

  private static void deleteDirectory(Path directory) throws IOException {
    if (!Files.exists(directory)) {
      return;
    }
    try (Stream<Path> paths = Files.walk(directory)) {
      Iterable<Path> deleteOrder =
          () -> paths.sorted(Comparator.reverseOrder()).iterator();
      for (Path path : deleteOrder) {
        Files.deleteIfExists(path);
      }
    }
  }

  private static void clearDirectoryExcept(Path directory, Path keepFile) throws IOException {
    if (!Files.exists(directory)) {
      return;
    }
    Path keepName = keepFile.getFileName();
    try (DirectoryStream<Path> entries = Files.newDirectoryStream(directory)) {
      for (Path entry : entries) {
        if (!entry.getFileName().equals(keepName)) {
          deleteDirectory(entry);
        }
      }
    }
  }

  static final class PreparedConfiguration {
    private final OzoneConfiguration configuration;
    private final int scmPort;
    private final int omPort;
    private final int s3gPort;
    private final int reconPort;
    private final List<OzoneConfiguration> datanodeConfigurations;

    PreparedConfiguration(OzoneConfiguration configuration, int scmPort, int omPort, int s3gPort, int reconPort,
        List<OzoneConfiguration> datanodeConfigurations) {
      this.configuration = Objects.requireNonNull(configuration,
          "configuration");
      this.scmPort = scmPort;
      this.omPort = omPort;
      this.s3gPort = s3gPort;
      this.reconPort = reconPort;
      this.datanodeConfigurations = Collections.unmodifiableList(
          new ArrayList<>(Objects.requireNonNull(datanodeConfigurations,
              "datanodeConfigurations")));
    }

    OzoneConfiguration getConfiguration() {
      return configuration;
    }

    int getScmPort() {
      return scmPort;
    }

    int getOmPort() {
      return omPort;
    }

    int getS3gPort() {
      return s3gPort;
    }

    int getReconPort() {
      return reconPort;
    }

    List<OzoneConfiguration> getDatanodeConfigurations() {
      return datanodeConfigurations;
    }
  }

  private Set<Integer> excludedDynamicPorts(PersistedPortState persistedPorts) throws IOException {
    Set<Integer> excluded = new HashSet<>(persistedPorts.ports());
    addIfPositive(excluded, config.getScmPort());
    addIfPositive(excluded, config.getOmPort());
    if (config.isS3gEnabled()) {
      addIfPositive(excluded, config.getS3gPort());
    }
    if (config.isReconEnabled()) {
      addIfPositive(excluded, config.getReconPort());
    }
    return excluded;
  }

  private static void addIfPositive(Set<Integer> ports, int port) {
    if (port > 0) {
      ports.add(port);
    }
  }

  /**
   * Allocates distinct local ports for the configuration being prepared.
   */
  static final class PortAllocator {
    // Non-ephemeral range outside macOS/Windows (49152-65535) and Linux (32768-60999) outbound port ranges.
    static final int DYNAMIC_PORT_MIN = 20_000;
    static final int DYNAMIC_PORT_MAX = 32_000;
    private static final int DYNAMIC_PORT_PROBES = 64;
    private static final int FALLBACK_EPHEMERAL_PROBES = 32;

    private final Set<Integer> reserved = new HashSet<>();
    private final Set<Integer> excluded;
    private final CheckedSupplier<Integer, IOException> freePorts;
    private final String bindHost;
    private final String secondaryBindHost;

    PortAllocator(Set<Integer> excluded) {
      this(excluded, LocalOzoneClusterConfig.DEFAULT_HOST, null);
    }

    PortAllocator(Set<Integer> excluded, String bindHost) {
      this(excluded, bindHost, null);
    }

    PortAllocator(Set<Integer> excluded, String bindHost, String secondaryBindHost) {
      this.excluded = excluded;
      this.freePorts = null;
      this.bindHost = bindHost;
      this.secondaryBindHost = Objects.equals(bindHost, secondaryBindHost) ? null : secondaryBindHost;
    }

    PortAllocator(Set<Integer> excluded, CheckedSupplier<Integer, IOException> freePorts) {
      this.excluded = excluded;
      this.freePorts = freePorts;
      this.bindHost = null;
      this.secondaryBindHost = null;
    }

    int reserve(int preferredPort) throws IOException {
      if (preferredPort > 0) {
        return reserveConfiguredPort(preferredPort);
      }
      if (freePorts == null) {
        int candidate = nextFreePort(bindHost, secondaryBindHost,
            port -> !excluded.contains(port) && !reserved.contains(port));
        reserved.add(candidate);
        return candidate;
      }

      while (true) {
        int candidate = freePorts.get();
        // A persisted or explicitly configured port may be reserved later in this run.
        if (!excluded.contains(candidate) && reserved.add(candidate)) {
          return candidate;
        }
      }
    }

    private int reserveConfiguredPort(int port) throws IOException {
      if (port > MAX_PORT) {
        throw new IOException("Port " + port + " is outside the valid range.");
      }
      if (!reserved.add(port)) {
        throw new IOException("Port " + port
            + " is configured more than once.");
      }
      return port;
    }

    private static InetAddress[] probeAddresses(String bindHost) throws IOException {
      InetAddress loopbackV4 = InetAddress.getByAddress(new byte[] {127, 0, 0, 1});
      InetAddress wildcardV4 = InetAddress.getByAddress(new byte[] {0, 0, 0, 0});
      if (bindHost == null || bindHost.isEmpty()
          || LocalOzoneClusterConfig.DEFAULT_HOST.equals(bindHost)
          || LocalOzoneClusterConfig.WILDCARD_HOST.equals(bindHost)
          || "localhost".equalsIgnoreCase(bindHost)) {
        return new InetAddress[] {loopbackV4, wildcardV4};
      }
      InetAddress explicit = InetAddress.getByName(bindHost);
      if (explicit instanceof Inet6Address) {
        return canBindEphemeral(explicit) ? new InetAddress[] {explicit} : new InetAddress[0];
      }
      return new InetAddress[] {explicit, loopbackV4, wildcardV4};
    }

    private static boolean canBindEphemeral(InetAddress address) {
      try (ServerSocket socket = new ServerSocket()) {
        socket.setReuseAddress(false);
        socket.bind(new InetSocketAddress(address, 0), 1);
        return true;
      } catch (IOException ex) {
        return false;
      }
    }

    static boolean isPortBindable(int port, InetAddress... addresses) {
      for (InetAddress address : addresses) {
        try (ServerSocket socket = new ServerSocket()) {
          // Disable SO_REUSEADDR before bind so occupied loopback/wildcard listeners fail on BSD/macOS.
          socket.setReuseAddress(false);
          socket.bind(new InetSocketAddress(address, port), 1);
        } catch (IOException ex) {
          return false;
        }
      }
      try (ServerSocket socket = new ServerSocket()) {
        socket.setReuseAddress(false);
        socket.bind(new InetSocketAddress(port), 1);
      } catch (IOException ex) {
        return false;
      }
      return true;
    }

    private static InetAddress[] probeAddresses(String bindHost, String secondaryBindHost) throws IOException {
      List<InetAddress> addresses = new ArrayList<>();
      for (InetAddress address : probeAddresses(bindHost)) {
        if (!addresses.contains(address)) {
          addresses.add(address);
        }
      }
      if (secondaryBindHost != null && !secondaryBindHost.isEmpty()) {
        for (InetAddress address : probeAddresses(secondaryBindHost)) {
          if (!addresses.contains(address)) {
            addresses.add(address);
          }
        }
      }
      return addresses.toArray(new InetAddress[0]);
    }

    private static int nextFreePort(String bindHost, String secondaryBindHost, IntPredicate acceptable)
        throws IOException {
      InetAddress[] probeAddresses = probeAddresses(bindHost, secondaryBindHost);
      for (int attempt = 0; attempt < DYNAMIC_PORT_PROBES; attempt++) {
        int candidate = ThreadLocalRandom.current().nextInt(DYNAMIC_PORT_MIN, DYNAMIC_PORT_MAX);
        if (acceptable.test(candidate) && isPortBindable(candidate, probeAddresses)) {
          return candidate;
        }
      }
      InetSocketAddress fallbackBind = probeAddresses.length > 0
          ? new InetSocketAddress(probeAddresses[0], 0) : new InetSocketAddress(0);
      for (int attempt = 0; attempt < FALLBACK_EPHEMERAL_PROBES; attempt++) {
        int candidate;
        try (ServerSocket socket = new ServerSocket()) {
          socket.setReuseAddress(false);
          socket.bind(fallbackBind, 1);
          candidate = socket.getLocalPort();
        }
        if (acceptable.test(candidate) && isPortBindable(candidate, probeAddresses)) {
          return candidate;
        }
      }
      throw new IOException("Unable to allocate a free local port.");
    }
  }

  /**
   * Persists dynamic port choices so repeated local starts keep stable
   * client-facing endpoints until the user explicitly formats storage.
   */
  static final class PersistedPortState {
    private final Path path;
    private final Properties properties = new Properties();
    private boolean dirty;

    private PersistedPortState(Path path) {
      this.path = path;
    }

    static PersistedPortState empty(Path path) {
      return new PersistedPortState(path);
    }

    static PersistedPortState load(Path path) throws IOException {
      PersistedPortState state = new PersistedPortState(path);
      if (!Files.exists(path)) {
        return state;
      }
      if (!Files.isRegularFile(path)) {
        throw new IOException("Local Ozone port state file " + path
            + " is not a regular file.");
      }
      try (InputStream input = Files.newInputStream(path)) {
        state.properties.load(input);
      }
      return state;
    }

    int get(String key) throws IOException {
      String value = properties.getProperty(key);
      if (value == null) {
        return 0;
      }
      String trimmedValue = value.trim();
      if (trimmedValue.isEmpty()) {
        return 0;
      }
      try {
        int port = Integer.parseInt(trimmedValue);
        if (port < 0 || port > MAX_PORT) {
          throw invalidPortValue(key, value);
        }
        return port;
      } catch (NumberFormatException ex) {
        throw invalidPortValue(key, value);
      }
    }

    Set<Integer> ports() throws IOException {
      Set<Integer> ports = new HashSet<>();
      for (String key : properties.stringPropertyNames()) {
        ports.add(get(key));
      }
      return ports;
    }

    void requireKeys(String[] keys) throws IOException {
      for (String key : keys) {
        if (get(key) <= 0) {
          throw new IOException("Local Ozone port state file " + path
              + " is missing required port key " + key + ".");
        }
      }
    }

    void set(String key, int port) {
      String value = Integer.toString(port);
      if (!value.equals(properties.getProperty(key))) {
        properties.setProperty(key, value);
        dirty = true;
      }
    }

    void store() throws IOException {
      if (!dirty && Files.exists(path)) {
        return;
      }
      Path tempFile = path.resolveSibling(path.getFileName() + ".tmp." + ProcessHandle.current().pid());
      try {
        try (OutputStream output = Files.newOutputStream(tempFile)) {
          properties.store(output, "Local Ozone reserved ports");
        }
        try {
          Files.move(tempFile, path, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (AtomicMoveNotSupportedException ex) {
          Files.move(tempFile, path, StandardCopyOption.REPLACE_EXISTING);
        }
      } finally {
        Files.deleteIfExists(tempFile);
      }
      dirty = false;
    }

    private static IOException invalidPortValue(String key, String value) {
      return new IOException("Invalid port value for " + key + ": " + value);
    }
  }
}
