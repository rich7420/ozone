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

import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;
import org.apache.hadoop.ozone.s3.LocalS3CorsPolicy;

/**
 * Configuration for a local Ozone cluster runtime.
 *
 * <p>The datanode count describes how many local datanode services should run
 * on the same host.
 */
public final class LocalOzoneClusterConfig {

  private static final String DEFAULT_DATA_DIR_PARENT = ".ozone";
  private static final String DEFAULT_DATA_DIR_NAME = "local";

  // Picocli annotation defaults require compile-time strings, so the CLI uses
  // this expression while the typed default below uses the same path fragments.
  static final String DEFAULT_DATA_DIR_VALUE =
      "${sys:user.home}${sys:file.separator}" + DEFAULT_DATA_DIR_PARENT
          + "${sys:file.separator}" + DEFAULT_DATA_DIR_NAME;
  static final String DEFAULT_FORMAT_MODE_VALUE = "if-needed";
  static final String DEFAULT_DATANODES_VALUE = "1";
  static final String DEFAULT_PORT_VALUE = "0";
  static final String DEFAULT_S3G_ENABLED_VALUE = "true";
  static final String DEFAULT_S3_AUTH_ENABLED_VALUE = "true";
  static final String DEFAULT_CORS_ENABLED_VALUE = "true";
  static final String DEFAULT_RECON_ENABLED_VALUE = "false";
  static final String DEFAULT_EPHEMERAL_VALUE = "false";
  static final String DEFAULT_STARTUP_TIMEOUT_VALUE = "PT2M";

  static final Path DEFAULT_DATA_DIR =
      Paths.get(System.getProperty("user.home"), DEFAULT_DATA_DIR_PARENT,
          DEFAULT_DATA_DIR_NAME)
          .toAbsolutePath()
          .normalize();
  static final FormatMode DEFAULT_FORMAT_MODE =
      FormatMode.fromString(DEFAULT_FORMAT_MODE_VALUE);
  static final int DEFAULT_DATANODES =
      Integer.parseInt(DEFAULT_DATANODES_VALUE);
  static final String DEFAULT_HOST = "127.0.0.1";
  static final String WILDCARD_HOST = "0.0.0.0";
  static final int DEFAULT_PORT = Integer.parseInt(DEFAULT_PORT_VALUE);
  static final boolean DEFAULT_S3G_ENABLED =
      Boolean.parseBoolean(DEFAULT_S3G_ENABLED_VALUE);
  static final boolean DEFAULT_S3_AUTH_ENABLED =
      Boolean.parseBoolean(DEFAULT_S3_AUTH_ENABLED_VALUE);
  static final boolean DEFAULT_RECON_ENABLED =
      Boolean.parseBoolean(DEFAULT_RECON_ENABLED_VALUE);
  static final boolean DEFAULT_EPHEMERAL =
      Boolean.parseBoolean(DEFAULT_EPHEMERAL_VALUE);
  static final Duration DEFAULT_STARTUP_TIMEOUT =
      Duration.parse(DEFAULT_STARTUP_TIMEOUT_VALUE);
  static final String LOCAL_S3_ACCESS_KEY = "admin";
  static final String LOCAL_S3_SECRET_KEY = "admin123";
  static final String LOCAL_S3_REGION = "us-east-1";

  private static final Pattern ACCESS_KEY_PATTERN = Pattern.compile("^[A-Za-z0-9._-]{1,128}$");
  private static final Pattern REGION_PATTERN = Pattern.compile("^[a-z0-9-]{1,64}$");

  private final Path dataDir;
  private final FormatMode formatMode;
  private final int datanodes;
  private final String host;
  private final String bindHost;
  private final String s3BindHost;
  private final int scmPort;
  private final int omPort;
  private final int s3gPort;
  private final boolean s3gEnabled;
  private final boolean s3AuthEnabled;
  private final String s3AccessKey;
  private final String s3SecretKey;
  private final String s3Region;
  private final boolean s3AccessKeyExplicit;
  private final boolean s3SecretKeyExplicit;
  private final int reconPort;
  private final boolean reconEnabled;
  private final boolean ephemeral;
  private final DurabilityMode durabilityMode;
  private final boolean durabilityModeExplicit;
  private final Duration startupTimeout;
  private final List<BucketSpec> bucketSpecs;
  private final List<String> buckets;
  private final CorsMode corsMode;
  private final List<String> corsOrigins;
  private final Path endpointFile;

  private LocalOzoneClusterConfig(Builder builder) {
    dataDir = Objects.requireNonNull(builder.dataDir, "dataDir")
        .toAbsolutePath()
        .normalize();
    formatMode = Objects.requireNonNull(builder.formatMode, "formatMode");
    datanodes = builder.datanodes;
    host = Objects.requireNonNull(builder.host, "host");
    // Defaults to host rather than WILDCARD_HOST: the local runtime binds loopback by default.
    bindHost = (builder.bindHost != null && !builder.bindHost.isEmpty()) ? builder.bindHost : host;
    s3BindHost = (builder.s3BindHost != null && !builder.s3BindHost.isEmpty()) ? builder.s3BindHost : bindHost;
    scmPort = builder.scmPort;
    omPort = builder.omPort;
    s3gPort = builder.s3gPort;
    s3gEnabled = builder.s3gEnabled;
    s3AuthEnabled = builder.s3AuthEnabled;
    s3AccessKey = validateS3AccessKey(builder.s3AccessKey);
    s3SecretKey = validateS3SecretKey(builder.s3SecretKey);
    s3Region = validateS3Region(builder.s3Region);
    s3AccessKeyExplicit = builder.s3AccessKeyExplicit;
    s3SecretKeyExplicit = builder.s3SecretKeyExplicit;
    reconPort = builder.reconPort;
    reconEnabled = builder.reconEnabled;
    ephemeral = builder.ephemeral;
    durabilityModeExplicit = builder.durabilityMode != null;
    durabilityMode = durabilityModeExplicit
        ? builder.durabilityMode
        : (ephemeral ? DurabilityMode.RELAXED : DurabilityMode.STANDARD);
    startupTimeout = Objects.requireNonNull(builder.startupTimeout,
        "startupTimeout");
    bucketSpecs = normalizeBucketSpecs(builder.buckets);
    List<String> bucketNames = new ArrayList<>(bucketSpecs.size());
    for (BucketSpec spec : bucketSpecs) {
      bucketNames.add(spec.getName());
    }
    buckets = Collections.unmodifiableList(bucketNames);
    CorsMode requestedCorsMode = Objects.requireNonNull(builder.corsMode, "corsMode");
    if (requestedCorsMode == CorsMode.DISABLED) {
      if (!builder.corsOrigins.isEmpty()) {
        throw new IllegalArgumentException("Disabled CORS cannot be combined with explicit CORS origins.");
      }
      corsMode = CorsMode.DISABLED;
      corsOrigins = Collections.emptyList();
    } else if (requestedCorsMode == CorsMode.EXPLICIT || !builder.corsOrigins.isEmpty()) {
      corsOrigins = normalizeCorsOrigins(builder.corsOrigins);
      if (corsOrigins.isEmpty()) {
        throw new IllegalArgumentException("At least one CORS origin must be specified.");
      }
      corsMode = CorsMode.EXPLICIT;
    } else {
      corsMode = CorsMode.DEFAULT;
      corsOrigins = Collections.emptyList();
    }
    endpointFile = builder.endpointFile != null
        ? builder.endpointFile.toAbsolutePath().normalize() : null;
  }

  private static List<String> normalizeCorsOrigins(List<String> rawOrigins) {
    if (rawOrigins == null || rawOrigins.isEmpty()) {
      return Collections.emptyList();
    }
    Set<String> normalized = new LinkedHashSet<>();
    for (String raw : rawOrigins) {
      normalized.add(LocalS3CorsPolicy.validateAndNormalizeOrigin(raw));
    }
    return Collections.unmodifiableList(new ArrayList<>(normalized));
  }

  static String validateS3AccessKey(String accessKey) {
    if (accessKey == null || !ACCESS_KEY_PATTERN.matcher(accessKey).matches()) {
      throw new IllegalArgumentException(
          "Local S3 access key must be 1 to 128 characters matching [A-Za-z0-9._-].");
    }
    return accessKey;
  }

  static String validateS3SecretKey(String secretKey) {
    if (secretKey == null || secretKey.isEmpty()) {
      throw new IllegalArgumentException("Local S3 secret key must not be empty.");
    }
    if (secretKey.indexOf('\n') >= 0 || secretKey.indexOf('\r') >= 0 || secretKey.indexOf('\0') >= 0) {
      throw new IllegalArgumentException("Local S3 secret key must not contain control characters.");
    }
    return secretKey;
  }

  static String validateS3Region(String region) {
    if (region == null || !REGION_PATTERN.matcher(region).matches()) {
      throw new IllegalArgumentException(
          "Local S3 region must be 1 to 64 lowercase characters matching [a-z0-9-].");
    }
    return region;
  }

  private static List<BucketSpec> normalizeBucketSpecs(List<String> rawBuckets) {
    if (rawBuckets == null || rawBuckets.isEmpty()) {
      return Collections.emptyList();
    }
    Map<String, BucketSpec> deduplicated = new LinkedHashMap<>();
    for (String rawBucket : rawBuckets) {
      BucketSpec spec = BucketSpec.parse(Objects.requireNonNull(rawBucket, "bucket"));
      BucketSpec existing = deduplicated.get(spec.getName());
      if (existing == null) {
        deduplicated.put(spec.getName(), spec);
      } else if (existing.getLayout() != spec.getLayout()) {
        if (existing.getLayout() == BucketLayoutMode.DEFAULT && spec.getLayout() == BucketLayoutMode.OBS) {
          deduplicated.put(spec.getName(), spec);
        } else if (!(existing.getLayout() == BucketLayoutMode.OBS && spec.getLayout() == BucketLayoutMode.DEFAULT)) {
          throw new IllegalArgumentException("Conflicting layouts for --bucket '" + spec.getName()
              + "': " + existing.getLayout().name().toLowerCase(Locale.ROOT)
              + " vs " + spec.getLayout().name().toLowerCase(Locale.ROOT) + ".");
        }
      }
    }
    return Collections.unmodifiableList(new ArrayList<>(deduplicated.values()));
  }

  public Path getDataDir() {
    return dataDir;
  }

  public FormatMode getFormatMode() {
    return formatMode;
  }

  public int getDatanodes() {
    return datanodes;
  }

  public String getHost() {
    return host;
  }

  public String getBindHost() {
    return bindHost;
  }

  public String getS3BindHost() {
    return s3BindHost;
  }

  /**
   * Returns the SCM client RPC port. Port {@code 0} asks the runtime to choose
   * an available local port.
   */
  public int getScmPort() {
    return scmPort;
  }

  /**
   * Returns the OM RPC port. Port {@code 0} asks the runtime to choose
   * an available local port.
   */
  public int getOmPort() {
    return omPort;
  }

  /**
   * Returns the S3 Gateway HTTP port. Port {@code 0} asks the runtime to
   * choose an available local port.
   */
  public int getS3gPort() {
    return s3gPort;
  }

  /**
   * Returns whether the local runtime should include S3 Gateway.
   */
  public boolean isS3gEnabled() {
    return s3gEnabled;
  }

  /**
   * Returns whether the local S3 Gateway enforces AWS SigV4 credentials in memory.
   */
  public boolean isS3AuthEnabled() {
    return s3AuthEnabled;
  }

  public String getS3AccessKey() {
    return s3AccessKey;
  }

  public String getS3SecretKey() {
    return s3SecretKey;
  }

  public String getS3Region() {
    return s3Region;
  }

  boolean isS3SecretKeyExplicit() {
    return s3SecretKeyExplicit;
  }

  boolean hasExplicitS3Credentials() {
    return s3AccessKeyExplicit || s3SecretKeyExplicit;
  }

  boolean isUsingDefaultS3SecretKey() {
    return LOCAL_S3_SECRET_KEY.equals(s3SecretKey);
  }

  /**
   * Returns the Recon HTTP port. Port {@code 0} asks the runtime to choose an
   * available local port.
   */
  public int getReconPort() {
    return reconPort;
  }

  public boolean isReconEnabled() {
    return reconEnabled;
  }

  /**
   * Returns whether the local runtime should remove its data directory when it
   * shuts down.
   */
  public boolean isEphemeral() {
    return ephemeral;
  }

  /**
   * Returns the Raft log durability mode for the local runtime.
   * Persistent clusters default to {@link DurabilityMode#STANDARD}; ephemeral clusters default to
   * {@link DurabilityMode#RELAXED}.
   */
  public DurabilityMode getDurabilityMode() {
    return durabilityMode;
  }

  boolean isDurabilityModeExplicit() {
    return durabilityModeExplicit;
  }

  /**
   * Returns how long the launcher should wait for local services to become
   * ready before failing startup.
   */
  public Duration getStartupTimeout() {
    return startupTimeout;
  }

  /**
   * Returns the deduplicated list of S3 bucket names to create on startup.
   */
  public List<String> getBuckets() {
    return buckets;
  }

  /**
   * Returns the deduplicated list of S3 bucket specifications (name and layout) to create on startup.
   */
  public List<BucketSpec> getBucketSpecs() {
    return bucketSpecs;
  }

  /**
   * Returns the CORS policy mode for the embedded local S3 Gateway.
   */
  public CorsMode getCorsMode() {
    return corsMode;
  }

  /**
   * Returns the normalized explicit CORS origins when {@link #getCorsMode()} is
   * {@link CorsMode#EXPLICIT}, or an empty list otherwise.
   */
  public List<String> getCorsOrigins() {
    return corsOrigins;
  }

  /**
   * Resolves the effective embedded local S3 CORS policy, or {@code null} when CORS is disabled.
   *
   * <p>In {@link CorsMode#DEFAULT} mode, exact loopback origins are permitted when local S3 SigV4
   * authentication is active; when {@code --no-s3-auth} is set, CORS stays disabled unless origins
   * are explicitly configured.
   */
  LocalS3CorsPolicy resolveS3CorsPolicy() {
    if (!s3gEnabled || corsMode == CorsMode.DISABLED) {
      return null;
    }
    if (corsMode == CorsMode.EXPLICIT) {
      return LocalS3CorsPolicy.ofOrigins(corsOrigins);
    }
    return s3AuthEnabled ? LocalS3CorsPolicy.loopbackOnly() : null;
  }

  /**
   * Returns the path where runtime endpoints and credentials should be written, or null if disabled.
   */
  public Path getEndpointFile() {
    return endpointFile;
  }

  public static Builder builder() {
    return new Builder(DEFAULT_DATA_DIR);
  }

  public static Builder builder(Path dataDir) {
    return new Builder(dataDir);
  }

  /**
   * Browser CORS policy mode for the embedded local S3 Gateway.
   */
  public enum CorsMode {
    /** Allow exact loopback origins when local S3 auth is enabled; disabled when {@code --no-s3-auth} is set. */
    DEFAULT,
    /** Allow only the explicitly configured origin list (or {@code *}). */
    EXPLICIT,
    /** Disable built-in local S3 CORS handling completely. */
    DISABLED
  }

  /**
   * Storage initialization mode for the local runtime.
   */
  public enum FormatMode {
    /**
     * Initialize storage only when local metadata is missing or unformatted.
     * Existing local data is reused.
     */
    IF_NEEDED,

    /**
     * Always format local storage before startup. Existing local data may be
     * discarded.
     */
    ALWAYS,

    /**
     * Never format local storage. Startup should fail later if required storage
     * is not already initialized.
     */
    NEVER;

    public static FormatMode fromString(String value) {
      if (value == null) {
        throw new IllegalArgumentException("Format mode must not be null.");
      }
      String normalized = value.trim().toUpperCase(Locale.ROOT)
          .replace('-', '_');
      return valueOf(normalized);
    }
  }

  /**
   * Raft log flush durability mode for the local runtime.
   */
  public enum DurabilityMode {
    /**
     * Standard OM/SCM Raft log fsync on every metadata commit (default for persistent clusters;
     * single-node local datanode chunk writes use {@code STAND_ALONE/ONE}).
     */
    STANDARD,

    /**
     * Enables OM/SCM Ratis unsafe flush for lower local write latency (default for {@code --ephemeral}
     * clusters, where storage is discarded on shutdown).
     */
    RELAXED;

    public static DurabilityMode fromString(String value) {
      if (value == null) {
        throw new IllegalArgumentException("Durability mode must not be null.");
      }
      String normalized = value.trim().toUpperCase(Locale.ROOT);
      return valueOf(normalized);
    }
  }

  /**
   * Bucket layout selected for an initial local S3 bucket ({@code --bucket name[:obs|:fso]}).
   */
  public enum BucketLayoutMode {
    /** Unspecified layout: uses the S3 Gateway default on create and accepts any existing layout. */
    DEFAULT,
    /** Explicit Object Store (OBS) layout. */
    OBS,
    /** Explicit File System Optimized (FSO) layout for dual S3 and {@code ofs://} access. */
    FSO;

    public static BucketLayoutMode fromString(String value) {
      if (value == null) {
        throw new IllegalArgumentException("Bucket layout must not be null.");
      }
      String normalized = value.trim().toUpperCase(Locale.ROOT);
      if ("OBS".equals(normalized)) {
        return OBS;
      }
      if ("FSO".equals(normalized)) {
        return FSO;
      }
      throw new IllegalArgumentException("Unsupported bucket layout: " + value);
    }
  }

  /**
   * Parsed specification for an initial S3 bucket ({@code name}, {@code name:obs}, or {@code name:fso}).
   */
  public static final class BucketSpec {
    private final String name;
    private final BucketLayoutMode layout;

    BucketSpec(String name, BucketLayoutMode layout) {
      this.name = Objects.requireNonNull(name, "name");
      this.layout = Objects.requireNonNull(layout, "layout");
    }

    public static BucketSpec parse(String raw) {
      Objects.requireNonNull(raw, "bucket");
      String trimmed = raw.trim();
      int colon = trimmed.indexOf(':');
      if (colon < 0) {
        return new BucketSpec(trimmed, BucketLayoutMode.DEFAULT);
      }
      if (trimmed.indexOf(':', colon + 1) >= 0) {
        throw new IllegalArgumentException("Invalid bucket spec '" + trimmed
            + "'. Expected <name>, <name>:obs, or <name>:fso.");
      }
      String name = trimmed.substring(0, colon).trim();
      String layoutToken = trimmed.substring(colon + 1).trim();
      if (layoutToken.isEmpty()) {
        throw new IllegalArgumentException("Invalid bucket spec '" + trimmed
            + "'. Expected layout 'obs' or 'fso' after ':'.");
      }
      BucketLayoutMode layout;
      try {
        layout = BucketLayoutMode.fromString(layoutToken);
      } catch (IllegalArgumentException ex) {
        throw new IllegalArgumentException("Invalid bucket layout '" + layoutToken
            + "' in '" + trimmed + "'. Expected 'obs' or 'fso'.", ex);
      }
      return new BucketSpec(name, layout);
    }

    public String getName() {
      return name;
    }

    public BucketLayoutMode getLayout() {
      return layout;
    }

    public String format() {
      return layout == BucketLayoutMode.DEFAULT ? name : name + ":" + layout.name().toLowerCase(Locale.ROOT);
    }

    @Override
    public boolean equals(Object obj) {
      if (this == obj) {
        return true;
      }
      if (!(obj instanceof BucketSpec)) {
        return false;
      }
      BucketSpec other = (BucketSpec) obj;
      return name.equals(other.name) && layout == other.layout;
    }

    @Override
    public int hashCode() {
      return Objects.hash(name, layout);
    }

    @Override
    public String toString() {
      return format();
    }
  }

  /**
   * Builder for {@link LocalOzoneClusterConfig}.
   */
  public static final class Builder {

    private final Path dataDir;
    private FormatMode formatMode = DEFAULT_FORMAT_MODE;
    private int datanodes = DEFAULT_DATANODES;
    private String host = DEFAULT_HOST;
    private String bindHost;
    private String s3BindHost;
    private int scmPort = DEFAULT_PORT;
    private int omPort = DEFAULT_PORT;
    private int s3gPort = DEFAULT_PORT;
    private boolean s3gEnabled = DEFAULT_S3G_ENABLED;
    private boolean s3AuthEnabled = DEFAULT_S3_AUTH_ENABLED;
    private String s3AccessKey = LOCAL_S3_ACCESS_KEY;
    private String s3SecretKey = LOCAL_S3_SECRET_KEY;
    private String s3Region = LOCAL_S3_REGION;
    private boolean s3AccessKeyExplicit;
    private boolean s3SecretKeyExplicit;
    private int reconPort = DEFAULT_PORT;
    private boolean reconEnabled = DEFAULT_RECON_ENABLED;
    private boolean ephemeral = DEFAULT_EPHEMERAL;
    private DurabilityMode durabilityMode;
    private Duration startupTimeout = DEFAULT_STARTUP_TIMEOUT;
    private List<String> buckets = new ArrayList<>();
    private CorsMode corsMode = CorsMode.DEFAULT;
    private List<String> corsOrigins = new ArrayList<>();
    private Path endpointFile;

    private Builder(Path dataDir) {
      this.dataDir = dataDir;
    }

    public Builder setFormatMode(FormatMode value) {
      formatMode = value;
      return this;
    }

    public Builder setDatanodes(int value) {
      datanodes = value;
      return this;
    }

    public Builder setHost(String value) {
      host = value;
      return this;
    }

    public Builder setBindHost(String value) {
      bindHost = value;
      return this;
    }

    public Builder setS3BindHost(String value) {
      s3BindHost = value;
      return this;
    }

    public Builder setScmPort(int value) {
      scmPort = value;
      return this;
    }

    public Builder setOmPort(int value) {
      omPort = value;
      return this;
    }

    public Builder setS3gPort(int value) {
      s3gPort = value;
      return this;
    }

    public Builder setS3gEnabled(boolean value) {
      s3gEnabled = value;
      return this;
    }

    public Builder setS3AuthEnabled(boolean value) {
      s3AuthEnabled = value;
      return this;
    }

    public Builder setS3AccessKey(String value) {
      return setS3AccessKey(value, true);
    }

    Builder setS3AccessKey(String value, boolean explicit) {
      s3AccessKey = value;
      s3AccessKeyExplicit = explicit;
      return this;
    }

    public Builder setS3SecretKey(String value) {
      return setS3SecretKey(value, true);
    }

    Builder setS3SecretKey(String value, boolean explicit) {
      s3SecretKey = value;
      s3SecretKeyExplicit = explicit;
      return this;
    }

    public Builder setS3Region(String value) {
      s3Region = value;
      return this;
    }

    public Builder setReconPort(int value) {
      reconPort = value;
      return this;
    }

    public Builder setReconEnabled(boolean value) {
      reconEnabled = value;
      return this;
    }

    public Builder setEphemeral(boolean value) {
      ephemeral = value;
      return this;
    }

    public Builder setDurabilityMode(DurabilityMode value) {
      durabilityMode = value;
      return this;
    }

    public Builder setStartupTimeout(Duration value) {
      startupTimeout = value;
      return this;
    }

    public Builder setBuckets(List<String> values) {
      buckets = values == null ? new ArrayList<>() : new ArrayList<>(values);
      return this;
    }

    public Builder addBucket(String value) {
      buckets.add(Objects.requireNonNull(value, "bucket"));
      return this;
    }

    public Builder setCorsMode(CorsMode value) {
      corsMode = Objects.requireNonNull(value, "corsMode");
      return this;
    }

    public Builder setCorsOrigins(List<String> values) {
      corsOrigins = values == null ? new ArrayList<>() : new ArrayList<>(values);
      if (!corsOrigins.isEmpty()) {
        corsMode = CorsMode.EXPLICIT;
      }
      return this;
    }

    public Builder addCorsOrigin(String value) {
      corsOrigins.add(Objects.requireNonNull(value, "corsOrigin"));
      corsMode = CorsMode.EXPLICIT;
      return this;
    }

    public Builder setEndpointFile(Path value) {
      endpointFile = value;
      return this;
    }

    public LocalOzoneClusterConfig build() {
      return new LocalOzoneClusterConfig(this);
    }
  }
}
