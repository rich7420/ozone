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

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.regex.Pattern;
import org.apache.hadoop.hdds.HddsUtils;
import org.apache.hadoop.hdds.cli.AbstractSubcommand;
import org.apache.hadoop.hdds.cli.GenericCli;
import org.apache.hadoop.hdds.cli.HddsVersionProvider;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.hdds.conf.TimeDurationUtil;
import org.apache.hadoop.ozone.OmUtils;
import org.apache.hadoop.ozone.om.exceptions.OMException;
import org.apache.hadoop.ozone.s3.LocalS3CorsPolicy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.IExitCodeGenerator;
import picocli.CommandLine.ITypeConverter;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.Model.OptionSpec;
import picocli.CommandLine.Option;
import picocli.CommandLine.Parameters;

/**
 * CLI entry point for local single-node Ozone.
 */
@Command(name = "ozone local",
    description = "Run a single-node local Ozone cluster",
    versionProvider = HddsVersionProvider.class,
    mixinStandardHelpOptions = true,
    subcommands = {
        OzoneLocal.RunCommand.class,
        OzoneLocal.ExecCommand.class
    })
public class OzoneLocal extends GenericCli {

  private static final Logger LOG = LoggerFactory.getLogger(OzoneLocal.class);

  static final String ENV_DATA_DIR = "OZONE_LOCAL_DATA_DIR";
  static final String ENV_FORMAT = "OZONE_LOCAL_FORMAT";
  static final String ENV_DATANODES = "OZONE_LOCAL_DATANODES";
  static final String ENV_HOST = "OZONE_LOCAL_HOST";
  static final String ENV_BIND_HOST = "OZONE_LOCAL_BIND_HOST";
  static final String ENV_S3_BIND_HOST = "OZONE_LOCAL_S3_BIND_HOST";
  static final String ENV_SCM_PORT = "OZONE_LOCAL_SCM_PORT";
  static final String ENV_OM_PORT = "OZONE_LOCAL_OM_PORT";
  static final String ENV_S3G_ENABLED = "OZONE_LOCAL_S3G_ENABLED";
  static final String ENV_S3G_PORT = "OZONE_LOCAL_S3G_PORT";
  static final String ENV_ACCESS_KEY = "OZONE_LOCAL_ACCESS_KEY";
  static final String ENV_SECRET_KEY = "OZONE_LOCAL_SECRET_KEY";
  static final String ENV_SECRET_KEY_FILE = "OZONE_LOCAL_SECRET_KEY_FILE";
  static final String ENV_MINIO_ROOT_USER = "MINIO_ROOT_USER";
  static final String ENV_MINIO_ROOT_PASSWORD = "MINIO_ROOT_PASSWORD";
  static final String ENV_REGION = "OZONE_LOCAL_REGION";
  static final String ENV_S3_AUTH = "OZONE_LOCAL_S3_AUTH";
  static final String ENV_CORS = "OZONE_LOCAL_CORS";
  static final String ENV_CORS_ORIGINS = "OZONE_LOCAL_CORS_ORIGINS";
  static final String ENV_RECON_ENABLED = "OZONE_LOCAL_RECON_ENABLED";
  static final String ENV_RECON_PORT = "OZONE_LOCAL_RECON_PORT";
  static final String ENV_EPHEMERAL = "OZONE_LOCAL_EPHEMERAL";
  static final String ENV_DURABILITY = "OZONE_LOCAL_DURABILITY";
  static final String ENV_STARTUP_TIMEOUT = "OZONE_LOCAL_STARTUP_TIMEOUT";
  static final String ENV_BUCKETS = "OZONE_LOCAL_BUCKETS";
  static final String ENV_ENDPOINT_FILE = "OZONE_LOCAL_ENDPOINT_FILE";

  private static final String DEFAULT_DATA_DIR_VALUE = "${env:" + ENV_DATA_DIR
      + ":-" + LocalOzoneClusterConfig.DEFAULT_DATA_DIR_VALUE + "}";
  private static final String DEFAULT_FORMAT_VALUE = "${env:" + ENV_FORMAT
      + ":-" + LocalOzoneClusterConfig.DEFAULT_FORMAT_MODE_VALUE + "}";
  private static final String DEFAULT_DATANODES_VALUE = "${env:"
      + ENV_DATANODES + ":-" + LocalOzoneClusterConfig.DEFAULT_DATANODES_VALUE
      + "}";
  private static final String DEFAULT_HOST_VALUE = "${env:" + ENV_HOST
      + ":-" + LocalOzoneClusterConfig.DEFAULT_HOST + "}";
  private static final String DEFAULT_BIND_HOST_VALUE = "${env:" + ENV_BIND_HOST + "}";
  private static final String DEFAULT_S3_BIND_HOST_VALUE = "${env:" + ENV_S3_BIND_HOST + "}";
  private static final String DEFAULT_SCM_PORT_VALUE = "${env:"
      + ENV_SCM_PORT + ":-" + LocalOzoneClusterConfig.DEFAULT_PORT_VALUE
      + "}";
  private static final String DEFAULT_OM_PORT_VALUE = "${env:" + ENV_OM_PORT
      + ":-" + LocalOzoneClusterConfig.DEFAULT_PORT_VALUE + "}";
  private static final String DEFAULT_S3G_ENABLED_VALUE = "${env:"
      + ENV_S3G_ENABLED + ":-"
      + LocalOzoneClusterConfig.DEFAULT_S3G_ENABLED_VALUE + "}";
  private static final String DEFAULT_S3G_PORT_VALUE = "${env:" + ENV_S3G_PORT
      + ":-" + LocalOzoneClusterConfig.DEFAULT_PORT_VALUE + "}";
  private static final String DEFAULT_ACCESS_KEY_VALUE = "${env:" + ENV_ACCESS_KEY
      + ":-" + LocalOzoneClusterConfig.LOCAL_S3_ACCESS_KEY + "}";
  private static final String DEFAULT_REGION_VALUE = "${env:" + ENV_REGION
      + ":-" + LocalOzoneClusterConfig.LOCAL_S3_REGION + "}";
  private static final String DEFAULT_S3_AUTH_VALUE = "${env:" + ENV_S3_AUTH
      + ":-" + LocalOzoneClusterConfig.DEFAULT_S3_AUTH_ENABLED_VALUE + "}";
  private static final String DEFAULT_CORS_ENABLED_VALUE = "${env:" + ENV_CORS
      + ":-" + LocalOzoneClusterConfig.DEFAULT_CORS_ENABLED_VALUE + "}";
  private static final int MAX_SECRET_KEY_FILE_BYTES = 4096;
  private static final String DEFAULT_RECON_ENABLED_VALUE = "${env:"
      + ENV_RECON_ENABLED + ":-"
      + LocalOzoneClusterConfig.DEFAULT_RECON_ENABLED_VALUE + "}";
  private static final String DEFAULT_RECON_PORT_VALUE = "${env:"
      + ENV_RECON_PORT + ":-" + LocalOzoneClusterConfig.DEFAULT_PORT_VALUE
      + "}";
  private static final String DEFAULT_EPHEMERAL_VALUE = "${env:"
      + ENV_EPHEMERAL + ":-"
      + LocalOzoneClusterConfig.DEFAULT_EPHEMERAL_VALUE + "}";
  private static final String DEFAULT_DURABILITY_VALUE = "${env:" + ENV_DURABILITY + "}";
  private static final String DEFAULT_STARTUP_TIMEOUT_VALUE = "${env:"
      + ENV_STARTUP_TIMEOUT + ":-"
      + LocalOzoneClusterConfig.DEFAULT_STARTUP_TIMEOUT_VALUE + "}";
  private static final String DEFAULT_ENDPOINT_FILE_VALUE = "${env:" + ENV_ENDPOINT_FILE + "}";

  public OzoneLocal() {
    this(CommandLine.defaultFactory());
  }

  OzoneLocal(CommandLine.IFactory factory) {
    super(factory);
    CommandLine execCmd = getCmd().getSubcommands().get("exec");
    if (execCmd != null) {
      execCmd.setStopAtPositional(true);
    }
  }

  @Override
  public int execute(String[] argv) {
    if (argv == null || argv.length == 0) {
      return super.execute(argv);
    }
    ExecArgSplit split = splitExecArguments(argv);
    if (split == null) {
      return super.execute(argv);
    }
    CommandLine execCmd = getCmd().getSubcommands().get("exec");
    ExecCommand target = execCmd != null && execCmd.getCommand() instanceof ExecCommand
        ? (ExecCommand) execCmd.getCommand() : null;
    if (target == null) {
      return super.execute(argv);
    }
    target.setRawCommand(split.childCommand);
    try {
      return super.execute(split.ozoneArgs);
    } finally {
      target.setRawCommand(null);
    }
  }

  private ExecArgSplit splitExecArguments(String[] argv) {
    CommandLine execCmd = getCmd().getSubcommands().get("exec");
    if (execCmd == null) {
      return null;
    }
    CommandSpec rootSpec = getCmd().getCommandSpec();
    CommandSpec execSpec = execCmd.getCommandSpec();
    int i = 0;
    while (i < argv.length) {
      String token = argv[i];
      if (token == null || "--".equals(token)) {
        return null;
      }
      if (token.startsWith("-")) {
        int consumed = consumeOptionTokens(rootSpec, argv, i);
        if (consumed <= 0) {
          return null;
        }
        i += consumed;
        continue;
      }
      if (!"exec".equals(token)) {
        return null;
      }
      i++;
      break;
    }
    if (i >= argv.length) {
      return null;
    }
    while (i < argv.length) {
      String token = argv[i];
      if (token == null) {
        return null;
      }
      if ("--".equals(token)) {
        if (i + 1 >= argv.length) {
          return null;
        }
        return buildExecArgSplit(argv, i, i + 1);
      }
      if (token.startsWith("-")) {
        OptionSpec option = findOptionSpec(execSpec, token);
        if (option != null && (option.usageHelp() || option.versionHelp())) {
          return null;
        }
        int consumed = consumeOptionTokens(execSpec, argv, i);
        if (consumed <= 0) {
          return null;
        }
        i += consumed;
        continue;
      }
      return buildExecArgSplit(argv, i, i);
    }
    return null;
  }

  private static ExecArgSplit buildExecArgSplit(String[] argv, int ozonePrefixEnd, int childStart) {
    List<String> childCommand = Collections.unmodifiableList(
        new ArrayList<>(Arrays.asList(argv).subList(childStart, argv.length)));
    String[] ozoneArgs = new String[ozonePrefixEnd + 2];
    System.arraycopy(argv, 0, ozoneArgs, 0, ozonePrefixEnd);
    ozoneArgs[ozonePrefixEnd] = "--";
    ozoneArgs[ozonePrefixEnd + 1] = "exec-target";
    return new ExecArgSplit(ozoneArgs, childCommand);
  }

  private static OptionSpec findOptionSpec(CommandSpec spec, String token) {
    int eq = token.indexOf('=');
    String name = eq >= 0 ? token.substring(0, eq) : token;
    OptionSpec exact = spec.findOption(name);
    if (exact != null) {
      return exact;
    }
    if (token.startsWith("-D") && token.length() > 2) {
      return spec.findOption("-D");
    }
    return null;
  }

  private static int consumeOptionTokens(CommandSpec spec, String[] argv, int index) {
    String token = argv[index];
    int eq = token.indexOf('=');
    OptionSpec option = findOptionSpec(spec, token);
    if (option == null) {
      return 0;
    }
    if (eq >= 0 || (token.startsWith("-D") && token.length() > 2)) {
      return 1;
    }
    if (option.arity().min() > 0) {
      return index + 1 < argv.length ? 2 : 0;
    }
    return 1;
  }

  private record ExecArgSplit(String[] ozoneArgs, List<String> childCommand) { }

  @Override
  public void setConfigurationPath(String configPath) {
    // Configuration records a classpath resource by its bare name and LocalOzoneCluster#userConfiguredSource
    // compares names exactly, so a scheme-less path is absolutized: ./ozone-default.xml must stay a user
    // choice. A scheme (file:, hdfs:) cannot collide and java.nio would mangle it into a literal path, so
    // it passes through. fs.Path does the scheme check because it also rejects an empty value at parse.
    if (new org.apache.hadoop.fs.Path(configPath).toUri().getScheme() == null) {
      configPath = Paths.get(configPath).toAbsolutePath().normalize().toString();
    }
    super.setConfigurationPath(configPath);
  }

  @Override
  public void printError(Throwable error) {
    if (!(error instanceof StartupFailureException)) {
      super.printError(error);
      return;
    }

    super.printError(error.getCause());
    String hint = startupFailureHint(LOG.isInfoEnabled(), isVerbose());
    if (hint != null) {
      err().println(hint);
    }
  }

  static String startupFailureHint(boolean infoEnabled, boolean verbose) {
    if (infoEnabled && verbose) {
      return null;
    }
    if (!infoEnabled && !verbose) {
      return "For more detail, re-run with `ozone --loglevel INFO local run` for service logs,"
          + " or add --verbose for the full stack trace.";
    }
    if (!infoEnabled) {
      return "For service logs, re-run with `ozone --loglevel INFO local run`.";
    }
    return "For the full stack trace, add --verbose.";
  }

  public static void main(String[] args) {
    new OzoneLocal().run(args);
  }

  private static final class StartupFailureException extends Exception {

    private StartupFailureException(Throwable cause) {
      super(cause);
    }
  }

  @Command(name = "run",
      description = "Start SCM, OM, datanodes, and optional S3 Gateway and Recon in one local process")
  static class RunCommand extends AbstractSubcommand implements Callable<Void> {

    @Option(names = "--data-dir",
        defaultValue = DEFAULT_DATA_DIR_VALUE,
        description = "Persistent data directory for the local cluster")
    private Path dataDir;

    @Option(names = "--format",
        converter = FormatModeConverter.class,
        defaultValue = DEFAULT_FORMAT_VALUE,
        description = "Storage init mode: if-needed, always, never")
    private LocalOzoneClusterConfig.FormatMode formatMode;

    @Option(names = "--datanodes",
        defaultValue = DEFAULT_DATANODES_VALUE,
        description = "Number of datanodes to start")
    private int datanodes;

    @Option(names = "--host",
        defaultValue = DEFAULT_HOST_VALUE,
        description = "Advertised host to write into local service addresses")
    private String host;

    @Option(names = "--bind-host",
        defaultValue = DEFAULT_BIND_HOST_VALUE,
        description = "Bind host for HTTP and RPC listeners (default: --host)")
    private String bindHost;

    @Option(names = "--s3-bind-host",
        defaultValue = DEFAULT_S3_BIND_HOST_VALUE,
        description = "Bind host for S3 Gateway listeners only (default: --bind-host)")
    private String s3BindHost;

    @Option(names = "--scm-port",
        defaultValue = DEFAULT_SCM_PORT_VALUE,
        description = "SCM client RPC port (0 means auto-allocate)")
    private int scmPort;

    @Option(names = "--om-port",
        defaultValue = DEFAULT_OM_PORT_VALUE,
        description = "OM RPC port (0 means auto-allocate)")
    private int omPort;

    @Option(names = "--s3g-port",
        defaultValue = DEFAULT_S3G_PORT_VALUE,
        description = "S3 Gateway HTTP port (0 means auto-allocate)")
    private int s3gPort;

    @Option(names = "--s3g",
        negatable = true,
        defaultValue = DEFAULT_S3G_ENABLED_VALUE,
        fallbackValue = "true",
        description = "Enable S3 Gateway")
    private boolean s3gEnabled;

    @Option(names = "--access-key",
        defaultValue = DEFAULT_ACCESS_KEY_VALUE,
        description = "S3 access key enforced by the local S3 Gateway")
    private String accessKey;

    @Option(names = "--secret-key",
        description = "S3 secret key enforced by the local S3 Gateway (prefer " + ENV_SECRET_KEY
            + " or --secret-key-file to keep secrets out of process lists)")
    private String secretKey;

    @Option(names = "--secret-key-file",
        description = "Read the local S3 secret key from a UTF-8 file (defaults to " + ENV_SECRET_KEY_FILE + ")")
    private String secretKeyFile;

    @Option(names = "--region",
        defaultValue = DEFAULT_REGION_VALUE,
        description = "S3 signing region enforced by the local S3 Gateway")
    private String region;

    @Option(names = "--s3-auth",
        negatable = true,
        defaultValue = DEFAULT_S3_AUTH_VALUE,
        fallbackValue = "true",
        description = "Enforce AWS SigV4 credentials on the local S3 Gateway")
    private boolean s3AuthEnabled;

    @Option(names = "--cors",
        negatable = true,
        defaultValue = DEFAULT_CORS_ENABLED_VALUE,
        fallbackValue = "true",
        description = "Enable built-in local S3 browser CORS (defaults to loopback origins when S3 auth is enabled)")
    private boolean corsEnabled;

    @Option(names = "--cors-origin",
        description = "Allowed browser CORS origin such as http://localhost:3000 or '*' "
            + "(repeatable or comma-separated; defaults to " + ENV_CORS_ORIGINS + ")")
    private List<String> corsOrigins;

    @Option(names = "--recon-port",
        defaultValue = DEFAULT_RECON_PORT_VALUE,
        description = "Recon HTTP port (0 means auto-allocate)")
    private int reconPort;

    @Option(names = "--recon",
        negatable = true,
        defaultValue = DEFAULT_RECON_ENABLED_VALUE,
        fallbackValue = "true",
        description = "Enable Recon")
    private boolean reconEnabled;

    @Option(names = "--ephemeral",
        negatable = true,
        defaultValue = DEFAULT_EPHEMERAL_VALUE,
        fallbackValue = "true",
        description = "Delete the data directory on shutdown (uses a temporary directory if --data-dir is unset)")
    private boolean ephemeral;

    @Option(names = "--durability",
        converter = DurabilityModeConverter.class,
        defaultValue = DEFAULT_DURABILITY_VALUE,
        description = "Ratis log durability: standard (default for persistent) or relaxed (default for --ephemeral)")
    private LocalOzoneClusterConfig.DurabilityMode durabilityMode;

    @Option(names = "--startup-timeout",
        converter = DurationConverter.class,
        defaultValue = DEFAULT_STARTUP_TIMEOUT_VALUE,
        description = "How long to wait for the local cluster to become ready")
    private Duration startupTimeout;

    @Option(names = "--bucket",
        description = "Create an S3 bucket on startup as <name>, <name>:obs, or <name>:fso "
            + "(repeatable or comma-separated; defaults to " + ENV_BUCKETS + ")")
    private List<String> buckets;

    @Option(names = "--endpoint-file",
        defaultValue = DEFAULT_ENDPOINT_FILE_VALUE,
        description = "Write runtime endpoints and credentials as key=value pairs after startup")
    private String endpointFile;

    @Override
    public Void call() throws Exception {
      LocalOzoneClusterConfig config = resolveConfig();
      try (LocalOzoneRuntime runtime = createRuntime(config, getOzoneConf());
          PublishedEndpointFile publishedEndpointFile = new PublishedEndpointFile(config.getEndpointFile())) {
        start(runtime);
        awaitShutdown(runtime, publishedEndpointFile, () -> {
          publishedEndpointFile.publish(runtime, config);
          printSummary(runtime, config);
        });
      }
      return null;
    }

    /** Wraps startup failures so {@link OzoneLocal#printError} can print the cause and then the hint. */
    void start(LocalOzoneRuntime runtime) throws Exception {
      try {
        runtime.start();
      } catch (Exception ex) {
        throw new StartupFailureException(ex);
      }
    }

    LocalOzoneRuntime createRuntime(LocalOzoneClusterConfig config, OzoneConfiguration seedConfiguration) {
      return new LocalOzoneCluster(config, seedConfiguration);
    }

    private void printSummary(LocalOzoneRuntime runtime, LocalOzoneClusterConfig config) {
      out().println("Local Ozone is running from " + config.getDataDir());
      out().println("SCM RPC: " + HddsUtils.getHostPortString(runtime.getDisplayHost(), runtime.getScmPort()));
      out().println("OM RPC: " + HddsUtils.getHostPortString(runtime.getDisplayHost(), runtime.getOmPort()));
      out().println("OFS URI: " + runtime.getOfsUri());
      if (config.isS3gEnabled()) {
        out().println("S3 endpoint: " + runtime.getS3Endpoint());
        String s3HealthEndpoint = runtime.getS3HealthEndpoint();
        if (s3HealthEndpoint != null && !s3HealthEndpoint.isEmpty()) {
          out().println("S3 health: " + s3HealthEndpoint);
        }
        out().println("Suggested local AWS settings:");
        out().println("AWS_ACCESS_KEY_ID=" + config.getS3AccessKey());
        out().println("AWS_SECRET_ACCESS_KEY="
            + (config.isS3SecretKeyExplicit() ? "<configured>" : config.getS3SecretKey()));
        out().println("AWS_REGION=" + config.getS3Region());
        out().println("AWS_ENDPOINT_URL_S3=" + runtime.getS3Endpoint());
        out().println("Use path-style addressing (AWS CLI: aws configure set default.s3.addressing_style path).");
        if (config.isS3AuthEnabled()) {
          out().println("Local S3 SigV4 authentication is enabled (pass --no-s3-auth to disable).");
        } else {
          out().println("Local S3 authentication is disabled (--no-s3-auth); the S3 Gateway accepts any credentials.");
        }
      }
      if (config.isReconEnabled()) {
        out().println("Recon endpoint: " + runtime.getReconEndpoint());
      }
      if (config.getDurabilityMode() == LocalOzoneClusterConfig.DurabilityMode.RELAXED && !config.isEphemeral()) {
        out().println("Ratis durability is relaxed (--durability relaxed): recent writes may be lost on hard crash.");
      }
      out().println("Press Ctrl+C to stop.");
      out().flush();
    }

    /**
     * Registers JVM shutdown cleanup, publishes readiness outputs via {@code onReady}, and blocks until
     * the JVM is asked to shut down (for example by Ctrl+C).
     */
    void awaitShutdown(LocalOzoneRuntime runtime, PublishedEndpointFile publishedEndpointFile,
        CheckedRunnable onReady) throws Exception {
      CountDownLatch stopped = new CountDownLatch(1);
      Thread shutdownHook = new Thread(() -> {
        try {
          publishedEndpointFile.close();
        } catch (Exception ex) {
          LOG.warn("Failed to remove endpoint file", ex);
        }
        try {
          runtime.close();
        } catch (Exception ex) {
          LOG.warn("Failed to close ozone local runtime", ex);
        } finally {
          stopped.countDown();
        }
      }, "ozone-local-shutdown");
      Runtime.getRuntime().addShutdownHook(shutdownHook);
      try {
        onReady.run();
        stopped.await();
      } finally {
        try {
          Runtime.getRuntime().removeShutdownHook(shutdownHook);
        } catch (IllegalStateException ignored) {
          // JVM shutdown is already in progress.
        }
      }
    }

    @FunctionalInterface
    interface CheckedRunnable {
      void run() throws Exception;
    }

    LocalOzoneClusterConfig resolveConfig() {
      if (datanodes < 1) {
        throw new IllegalArgumentException(
            "Datanode count for --datanodes must be at least 1.");
      }
      validatePort(scmPort, "--scm-port");
      validatePort(omPort, "--om-port");
      validatePort(s3gPort, "--s3g-port");
      validatePort(reconPort, "--recon-port");
      validateStartupTimeout();
      List<String> resolvedBuckets = resolveBuckets();
      if (!resolvedBuckets.isEmpty() && !s3gEnabled) {
        throw new IllegalArgumentException("Option --bucket requires S3 Gateway to be enabled.");
      }
      Path resolvedEndpointFile = resolveEndpointFile();
      ResolvedS3Credentials credentials = resolveS3Credentials();
      ResolvedCorsConfig resolvedCors = resolveCorsConfig();

      return LocalOzoneClusterConfig.builder(resolveDataDir())
          .setFormatMode(formatMode)
          .setDatanodes(datanodes)
          .setHost(host)
          .setBindHost(bindHost)
          .setS3BindHost(s3BindHost)
          .setScmPort(scmPort)
          .setOmPort(omPort)
          .setS3gPort(s3gPort)
          .setS3gEnabled(s3gEnabled)
          .setS3AuthEnabled(s3AuthEnabled)
          .setS3AccessKey(credentials.accessKey, credentials.accessKeyExplicit)
          .setS3SecretKey(credentials.secretKey, credentials.secretKeyExplicit)
          .setS3Region(region)
          .setReconPort(reconPort)
          .setReconEnabled(reconEnabled)
          .setEphemeral(ephemeral)
          .setDurabilityMode(durabilityMode)
          .setStartupTimeout(startupTimeout)
          .setBuckets(resolvedBuckets)
          .setCorsMode(resolvedCors.mode)
          .setCorsOrigins(resolvedCors.origins)
          .setEndpointFile(resolvedEndpointFile)
          .build();
    }

    private ResolvedCorsConfig resolveCorsConfig() {
      boolean cliCorsFlag = isOptionMatched("--cors") || isOptionMatched("--no-cors");
      boolean cliOrigins = isOptionMatched("--cors-origin");
      String envOrigins = envValue(ENV_CORS_ORIGINS);
      boolean hasEnvOrigins = envOrigins != null && !envOrigins.isEmpty();

      if (cliCorsFlag && !corsEnabled) {
        if (cliOrigins) {
          throw new IllegalArgumentException("Options --no-cors and --cors-origin cannot be combined.");
        }
        return new ResolvedCorsConfig(LocalOzoneClusterConfig.CorsMode.DISABLED, Collections.emptyList());
      }
      if (cliOrigins) {
        if (!s3gEnabled) {
          throw new IllegalArgumentException("Option --cors-origin requires S3 Gateway to be enabled.");
        }
        return new ResolvedCorsConfig(
            LocalOzoneClusterConfig.CorsMode.EXPLICIT,
            parseCorsOrigins(corsOrigins == null ? Collections.emptyList() : corsOrigins, "--cors-origin"));
      }
      if (!corsEnabled) {
        if (hasEnvOrigins) {
          throw new IllegalArgumentException(
              "Conflicting CORS configuration: " + ENV_CORS + "=false cannot be combined with "
                  + ENV_CORS_ORIGINS + ".");
        }
        return new ResolvedCorsConfig(LocalOzoneClusterConfig.CorsMode.DISABLED, Collections.emptyList());
      }
      if (hasEnvOrigins) {
        if (!s3gEnabled) {
          throw new IllegalArgumentException(
              "Environment variable " + ENV_CORS_ORIGINS + " requires S3 Gateway to be enabled.");
        }
        return new ResolvedCorsConfig(
            LocalOzoneClusterConfig.CorsMode.EXPLICIT,
            parseCorsOrigins(Collections.singletonList(envOrigins), ENV_CORS_ORIGINS));
      }
      return new ResolvedCorsConfig(LocalOzoneClusterConfig.CorsMode.DEFAULT, Collections.emptyList());
    }

    private static List<String> parseCorsOrigins(List<String> rawEntries, String source) {
      List<String> validated = new ArrayList<>();
      for (String entry : rawEntries) {
        String rawEntry = entry == null ? "" : entry;
        for (String part : rawEntry.split(",", -1)) {
          String trimmed = part.trim();
          if (trimmed.isEmpty()) {
            throw new IllegalArgumentException("CORS origin for " + source + " must not be empty.");
          }
          try {
            validated.add(LocalS3CorsPolicy.validateAndNormalizeOrigin(trimmed));
          } catch (IllegalArgumentException ex) {
            throw new IllegalArgumentException("Invalid value for " + source + ": " + ex.getMessage(), ex);
          }
        }
      }
      if (validated.isEmpty()) {
        throw new IllegalArgumentException("CORS origin for " + source + " must not be empty.");
      }
      return validated;
    }

    private record ResolvedCorsConfig(LocalOzoneClusterConfig.CorsMode mode, List<String> origins) { }

    private ResolvedS3Credentials resolveS3Credentials() {
      boolean cliAccess = isOptionMatched("--access-key");
      boolean envAccess = isEnvSet(ENV_ACCESS_KEY);
      boolean cliSecret = isOptionMatched("--secret-key");
      boolean cliSecretFile = isOptionMatched("--secret-key-file");
      if (cliSecret && cliSecretFile) {
        throw new IllegalArgumentException("Specify only one of --secret-key or --secret-key-file.");
      }
      if (s3gEnabled && !s3AuthEnabled && (cliSecret || cliSecretFile)) {
        throw new IllegalArgumentException(
            "Options --secret-key / --secret-key-file cannot be combined with --no-s3-auth.");
      }
      if (!s3gEnabled || !s3AuthEnabled) {
        String resolvedAccess = (cliAccess || envAccess)
            ? LocalOzoneClusterConfig.validateS3AccessKey(accessKey) : accessKey;
        String resolvedSecret = LocalOzoneClusterConfig.LOCAL_S3_SECRET_KEY;
        boolean secretExplicit = false;
        if (cliSecret) {
          resolvedSecret = LocalOzoneClusterConfig.validateS3SecretKey(secretKey);
          secretExplicit = true;
        } else if (cliSecretFile) {
          resolvedSecret = readSecretKeyFile(secretKeyFile, "--secret-key-file");
          secretExplicit = true;
        }
        return new ResolvedS3Credentials(resolvedAccess, s3gEnabled && (cliAccess || envAccess),
            resolvedSecret, secretExplicit);
      }

      String envSecret = envValue(ENV_SECRET_KEY);
      String envSecretFile = envValue(ENV_SECRET_KEY_FILE);
      boolean hasEnvSecret = envSecret != null && !envSecret.isEmpty();
      boolean hasEnvSecretFile = envSecretFile != null && !envSecretFile.isEmpty();
      if (!cliSecret && !cliSecretFile && hasEnvSecret && hasEnvSecretFile) {
        throw new IllegalArgumentException(
            "Specify only one of " + ENV_SECRET_KEY + " or " + ENV_SECRET_KEY_FILE + ".");
      }

      boolean hasOzoneAccess = cliAccess || envAccess;
      boolean hasOzoneSecret = cliSecret || cliSecretFile || hasEnvSecret || hasEnvSecretFile;
      if (!hasOzoneAccess && !hasOzoneSecret) {
        String minioUser = envValue(ENV_MINIO_ROOT_USER);
        String minioPassword = envValue(ENV_MINIO_ROOT_PASSWORD);
        boolean hasMinioUser = minioUser != null && !minioUser.isEmpty();
        boolean hasMinioPassword = minioPassword != null && !minioPassword.isEmpty();
        if (hasMinioUser != hasMinioPassword) {
          throw new IllegalArgumentException("Set both " + ENV_MINIO_ROOT_USER + " and "
              + ENV_MINIO_ROOT_PASSWORD + " together, or configure " + ENV_ACCESS_KEY + " / "
              + ENV_SECRET_KEY + ".");
        }
        if (hasMinioUser) {
          return new ResolvedS3Credentials(
              validateCredentialFromSource(minioUser, ENV_MINIO_ROOT_USER, true), true,
              validateCredentialFromSource(minioPassword, ENV_MINIO_ROOT_PASSWORD, false), true);
        }
      }

      String resolvedAccess = hasOzoneAccess
          ? LocalOzoneClusterConfig.validateS3AccessKey(accessKey) : accessKey;
      String resolvedSecret;
      boolean secretExplicit;
      if (cliSecret) {
        resolvedSecret = LocalOzoneClusterConfig.validateS3SecretKey(secretKey);
        secretExplicit = true;
      } else if (cliSecretFile) {
        resolvedSecret = readSecretKeyFile(secretKeyFile, "--secret-key-file");
        secretExplicit = true;
      } else if (hasEnvSecret) {
        resolvedSecret = validateCredentialFromSource(envSecret, ENV_SECRET_KEY, false);
        secretExplicit = true;
      } else if (hasEnvSecretFile) {
        resolvedSecret = readSecretKeyFile(envSecretFile, ENV_SECRET_KEY_FILE);
        secretExplicit = true;
      } else {
        resolvedSecret = LocalOzoneClusterConfig.LOCAL_S3_SECRET_KEY;
        secretExplicit = false;
      }
      return new ResolvedS3Credentials(resolvedAccess, hasOzoneAccess, resolvedSecret, secretExplicit);
    }

    private static String validateCredentialFromSource(String value, String source, boolean isAccessKey) {
      try {
        return isAccessKey
            ? LocalOzoneClusterConfig.validateS3AccessKey(value)
            : LocalOzoneClusterConfig.validateS3SecretKey(value);
      } catch (IllegalArgumentException ex) {
        throw new IllegalArgumentException("Invalid value for " + source + ": " + ex.getMessage(), ex);
      }
    }

    private static String readSecretKeyFile(String rawPath, String source) {
      if (rawPath == null || rawPath.isEmpty()) {
        throw new IllegalArgumentException("Path for " + source + " must not be empty.");
      }
      if (rawPath.indexOf('\n') >= 0 || rawPath.indexOf('\r') >= 0 || rawPath.indexOf('\0') >= 0) {
        throw new IllegalArgumentException("Path for " + source + " must not contain control characters.");
      }
      Path path;
      try {
        path = Paths.get(rawPath);
      } catch (InvalidPathException ex) {
        throw new IllegalArgumentException("Invalid path for " + source + ": " + rawPath, ex);
      }
      if (!Files.exists(path) || Files.isDirectory(path)) {
        throw new IllegalArgumentException("Secret key file for " + source + " does not exist or is a directory: "
            + path);
      }
      try {
        long size = Files.size(path);
        if (size > MAX_SECRET_KEY_FILE_BYTES) {
          throw new IllegalArgumentException("Secret key file for " + source + " exceeds "
              + MAX_SECRET_KEY_FILE_BYTES + " bytes.");
        }
        String content = new String(Files.readAllBytes(path), StandardCharsets.UTF_8);
        if (content.endsWith("\r\n")) {
          content = content.substring(0, content.length() - 2);
        } else if (content.endsWith("\n")) {
          content = content.substring(0, content.length() - 1);
        }
        return LocalOzoneClusterConfig.validateS3SecretKey(content);
      } catch (IOException ex) {
        throw new IllegalArgumentException("Failed to read secret key file for " + source + ": " + ex.getMessage(),
            ex);
      }
    }

    private boolean isEnvSet(String name) {
      String value = envValue(name);
      return value != null && !value.isEmpty();
    }

    private record ResolvedS3Credentials(String accessKey, boolean accessKeyExplicit,
        String secretKey, boolean secretKeyExplicit) { }

    private List<String> resolveBuckets() {
      boolean cliSpecified = isOptionMatched("--bucket");
      List<String> rawEntries;
      String source;
      if (cliSpecified) {
        rawEntries = buckets == null ? Collections.emptyList() : buckets;
        source = "--bucket";
      } else {
        String envBuckets = envValue(ENV_BUCKETS);
        if (envBuckets == null || envBuckets.isEmpty()) {
          return Collections.emptyList();
        }
        rawEntries = Collections.singletonList(envBuckets);
        source = ENV_BUCKETS;
      }
      List<String> validated = new ArrayList<>();
      for (String entry : rawEntries) {
        String rawEntry = entry == null ? "" : entry;
        for (String part : rawEntry.split(",", -1)) {
          String trimmed = part.trim();
          if (trimmed.isEmpty()) {
            throw new IllegalArgumentException("Bucket name for " + source + " must not be empty.");
          }
          LocalOzoneClusterConfig.BucketSpec spec = LocalOzoneClusterConfig.BucketSpec.parse(trimmed);
          if (spec.getName().isEmpty()) {
            throw new IllegalArgumentException("Bucket name for " + source + " must not be empty.");
          }
          try {
            OmUtils.validateBucketName(spec.getName(), true);
          } catch (OMException ex) {
            throw new IllegalArgumentException("Invalid bucket name '" + spec.getName() + "' for " + source
                + ": " + ex.getMessage(), ex);
          }
          validated.add(spec.format());
        }
      }
      return validated;
    }

    private Path resolveEndpointFile() {
      boolean cliSpecified = isOptionMatched("--endpoint-file");
      if (endpointFile == null || endpointFile.isEmpty()) {
        if (cliSpecified) {
          throw new IllegalArgumentException("Path for --endpoint-file must not be empty.");
        }
        return null;
      }
      if (endpointFile.indexOf('\n') >= 0 || endpointFile.indexOf('\r') >= 0
          || endpointFile.indexOf('\0') >= 0) {
        throw new IllegalArgumentException("Path for --endpoint-file must not contain control characters.");
      }
      try {
        return Paths.get(endpointFile);
      } catch (InvalidPathException ex) {
        throw new IllegalArgumentException("Invalid path for --endpoint-file: " + endpointFile, ex);
      }
    }

    private Path resolveDataDir() {
      if (!ephemeral || isDataDirExplicitlyConfigured()) {
        return dataDir;
      }
      return Paths.get(System.getProperty("java.io.tmpdir"), "ozone-local-" + UUID.randomUUID());
    }

    private boolean isDataDirExplicitlyConfigured() {
      if (isOptionMatched("--data-dir")) {
        return true;
      }
      String envDataDir = envValue(ENV_DATA_DIR);
      return envDataDir != null && !envDataDir.isEmpty();
    }

    private boolean isOptionMatched(String optionName) {
      return spec() != null && spec().commandLine() != null
          && spec().commandLine().getParseResult() != null
          && spec().commandLine().getParseResult().hasMatchedOption(optionName);
    }

    String envValue(String name) {
      return System.getenv(name);
    }

    private void validateStartupTimeout() {
      if (startupTimeout.isZero() || startupTimeout.isNegative()) {
        throw new IllegalArgumentException(
            "Startup timeout for --startup-timeout must be greater than zero.");
      }
    }

    private static void validatePort(int value, String source) {
      if (value < 0 || value > 65_535) {
        throw new IllegalArgumentException("Port value for " + source
            + " must be between 0 and 65535.");
      }
    }

    private static final class FormatModeConverter
        implements ITypeConverter<LocalOzoneClusterConfig.FormatMode> {

      @Override
      public LocalOzoneClusterConfig.FormatMode convert(String value) {
        try {
          return LocalOzoneClusterConfig.FormatMode.fromString(value);
        } catch (IllegalArgumentException ex) {
          // picocli's wrapper names the option but not the value, which may come from OZONE_LOCAL_FORMAT.
          throw new CommandLine.TypeConversionException("Invalid format mode '" + value
              + "'. Expected one of: if-needed, always, never.");
        }
      }
    }

    private static final class DurabilityModeConverter
        implements ITypeConverter<LocalOzoneClusterConfig.DurabilityMode> {

      @Override
      public LocalOzoneClusterConfig.DurabilityMode convert(String value) {
        if (value == null || value.isBlank()) {
          return null;
        }
        try {
          return LocalOzoneClusterConfig.DurabilityMode.fromString(value);
        } catch (IllegalArgumentException ex) {
          throw new CommandLine.TypeConversionException("Invalid durability mode '" + value
              + "'. Expected one of: standard, relaxed.");
        }
      }
    }

    private static final class DurationConverter
        implements ITypeConverter<Duration> {

      @Override
      public Duration convert(String value) {
        String trimmed = value.trim();
        try {
          return Duration.parse(trimmed);
        } catch (DateTimeParseException ignored) {
          return parseHadoopStyleDuration(trimmed);
        }
      }

      private static Duration parseHadoopStyleDuration(String value) {
        if (LocalOzoneCluster.lacksTimeUnit(value)) {
          throw new CommandLine.TypeConversionException("Missing time unit in '" + value
              + "'. " + durationMessage());
        }
        try {
          return TimeDurationUtil.getDuration("--startup-timeout", value,
              TimeUnit.MILLISECONDS);
        } catch (RuntimeException ex) {
          throw new CommandLine.TypeConversionException("Invalid duration '" + value
              + "'. " + durationMessage());
        }
      }

      private static String durationMessage() {
        return "Use ISO-8601 like PT2M or Hadoop-style values like 120s.";
      }
    }
  }

  @Command(name = "exec",
      description = "Start a local Ozone cluster, run a command with runtime env vars, and shut down on exit")
  static class ExecCommand extends RunCommand implements IExitCodeGenerator {

    private static final long CHILD_TERMINATE_GRACE_SECONDS = 5L;
    private static final long CHILD_FORCE_REAP_SECONDS = 2L;
    private static final long STARTUP_UNWIND_WAIT_SECONDS = 15L;

    @Parameters(arity = "1..*", paramLabel = "COMMAND",
        description = "Command and arguments to execute (use '--' before command flags)")
    private List<String> command;

    private List<String> rawCommand;
    private int exitCode;

    void setRawCommand(List<String> rawCommand) {
      this.rawCommand = rawCommand;
    }

    @Override
    public Void call() throws Exception {
      List<String> effectiveCommand = rawCommand != null ? rawCommand : command;
      if (effectiveCommand == null || effectiveCommand.isEmpty() || effectiveCommand.get(0).isEmpty()) {
        throw new IllegalArgumentException("Command to execute must not be empty.");
      }
      LocalOzoneClusterConfig config = resolveConfig();
      LocalOzoneRuntime runtime = createRuntime(config, getOzoneConf());
      PublishedEndpointFile publishedEndpointFile = new PublishedEndpointFile(config.getEndpointFile());
      AtomicReference<Process> activeChild = new AtomicReference<>();
      AtomicReference<Thread> startupThread = new AtomicReference<>();
      CountDownLatch startupDone = new CountDownLatch(1);
      AtomicBoolean shutdownRequested = new AtomicBoolean(false);
      AtomicBoolean teardownClaimed = new AtomicBoolean(false);
      CountDownLatch teardownDone = new CountDownLatch(1);
      AtomicReference<Exception> teardownFailure = new AtomicReference<>();

      Runnable teardown = () -> {
        if (!teardownClaimed.compareAndSet(false, true)) {
          awaitLatch(teardownDone);
          return;
        }
        try {
          Thread starting = startupThread.get();
          if (starting != null && starting != Thread.currentThread()) {
            starting.interrupt();
            try {
              if (!startupDone.await(STARTUP_UNWIND_WAIT_SECONDS, TimeUnit.SECONDS)) {
                LOG.warn("Timed out waiting for local Ozone startup thread to unwind before exec teardown.");
              }
            } catch (InterruptedException ex) {
              Thread.currentThread().interrupt();
            }
          }
          Process child;
          synchronized (activeChild) {
            shutdownRequested.set(true);
            child = activeChild.get();
          }
          destroyProcessTree(child);
          try {
            publishedEndpointFile.close();
          } catch (Exception ex) {
            LOG.warn("Failed to remove endpoint file", ex);
            teardownFailure.compareAndSet(null, ex);
          }
          try {
            runtime.close();
          } catch (Exception ex) {
            LOG.warn("Failed to close ozone local runtime", ex);
            teardownFailure.compareAndSet(null, ex);
          }
        } finally {
          teardownDone.countDown();
        }
      };

      Thread shutdownHook = new Thread(() -> {
        shutdownRequested.set(true);
        teardown.run();
      }, "ozone-local-exec-shutdown");
      Runtime.getRuntime().addShutdownHook(shutdownHook);
      Throwable primaryError = null;
      try {
        startupThread.set(Thread.currentThread());
        try {
          start(runtime);
        } finally {
          startupThread.set(null);
          startupDone.countDown();
        }
        if (shutdownRequested.get()) {
          throw new InterruptedException("Shutdown requested during local Ozone startup.");
        }
        publishedEndpointFile.publish(runtime, config);
        Map<String, String> env = PublishedEndpointFile.buildExecEnvironment(runtime, config);
        exitCode = runChildCommand(effectiveCommand, env, activeChild, shutdownRequested);
      } catch (Throwable ex) {
        primaryError = ex;
        throw ex;
      } finally {
        // Keep the shutdown hook registered through ordinary teardown so SIGTERM mid-cleanup waits on teardownDone.
        if (!shutdownRequested.get()) {
          teardown.run();
        } else {
          awaitLatch(teardownDone);
        }
        try {
          Runtime.getRuntime().removeShutdownHook(shutdownHook);
        } catch (IllegalStateException ignored) {
          // JVM shutdown is already in progress.
        }
        Exception cleanupError = teardownFailure.get();
        if (cleanupError != null && primaryError == null) {
          throw cleanupError;
        }
      }
      return null;
    }

    int runChildCommand(List<String> cmd, Map<String, String> env,
        AtomicReference<Process> activeChild, AtomicBoolean shutdownRequested) throws Exception {
      ProcessBuilder pb = new ProcessBuilder(cmd);
      prepareChildEnvironment(pb.environment(), env);
      pb.inheritIO();
      Process process;
      synchronized (activeChild) {
        if (shutdownRequested.get()) {
          throw new InterruptedException("Shutdown requested before starting child command.");
        }
        process = pb.start();
        activeChild.set(process);
      }
      try {
        return process.waitFor();
      } catch (InterruptedException ex) {
        destroyProcessTree(process);
        Thread.currentThread().interrupt();
        throw ex;
      }
    }

    static void prepareChildEnvironment(Map<String, String> targetEnv, Map<String, String> localEnv) {
      if (localEnv.containsKey("AWS_ACCESS_KEY_ID")) {
        // Strip inherited session tokens so CI assumed-role credentials do not fail local SigV4.
        targetEnv.remove("AWS_SESSION_TOKEN");
        targetEnv.remove("AWS_SECURITY_TOKEN");
      }
      targetEnv.putAll(localEnv);
    }

    private static void awaitLatch(CountDownLatch latch) {
      try {
        latch.await();
      } catch (InterruptedException ex) {
        Thread.currentThread().interrupt();
      }
    }

    private static void destroyProcessTree(Process process) {
      if (process == null) {
        return;
      }
      Set<ProcessHandle> knownDescendants = new LinkedHashSet<>();
      collectDescendants(process, knownDescendants);
      for (ProcessHandle descendant : reverseList(knownDescendants)) {
        descendant.destroy();
      }
      if (process.isAlive()) {
        process.destroy();
      }
      long graceDeadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(CHILD_TERMINATE_GRACE_SECONDS);
      while (process.isAlive() && System.nanoTime() < graceDeadlineNanos) {
        collectDescendants(process, knownDescendants);
        for (ProcessHandle descendant : reverseList(knownDescendants)) {
          if (descendant.isAlive()) {
            descendant.destroy();
          }
        }
        long remainingMs = Math.max(1L,
            Math.min(100L, TimeUnit.NANOSECONDS.toMillis(graceDeadlineNanos - System.nanoTime())));
        try {
          if (process.waitFor(remainingMs, TimeUnit.MILLISECONDS)) {
            break;
          }
        } catch (InterruptedException ex) {
          Thread.currentThread().interrupt();
          break;
        }
      }
      collectDescendants(process, knownDescendants);
      for (ProcessHandle descendant : reverseList(knownDescendants)) {
        if (descendant.isAlive()) {
          descendant.destroyForcibly();
        }
      }
      if (process.isAlive()) {
        process.destroyForcibly();
      }
      long reapDeadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(CHILD_FORCE_REAP_SECONDS);
      awaitExitUntil(process.toHandle(), reapDeadlineNanos);
      for (ProcessHandle descendant : reverseList(knownDescendants)) {
        awaitExitUntil(descendant, reapDeadlineNanos);
      }
    }

    private static void collectDescendants(Process process, Set<ProcessHandle> target) {
      try {
        process.descendants().forEach(target::add);
      } catch (UnsupportedOperationException ignored) {
        // Process tree inspection is optional on unsupported platforms.
      }
    }

    private static List<ProcessHandle> reverseList(Set<ProcessHandle> handles) {
      List<ProcessHandle> list = new ArrayList<>(handles);
      Collections.reverse(list);
      return list;
    }

    private static void awaitExitUntil(ProcessHandle handle, long deadlineNanos) {
      if (!handle.isAlive()) {
        return;
      }
      long remainingMs = TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime());
      if (remainingMs <= 0L) {
        return;
      }
      try {
        handle.onExit().get(remainingMs, TimeUnit.MILLISECONDS);
      } catch (InterruptedException ex) {
        Thread.currentThread().interrupt();
      } catch (Exception ignored) {
        // Bounded reap deadline expired or handle exited concurrently.
      }
    }

    @Override
    public int getExitCode() {
      return exitCode;
    }
  }

  /**
   * Publishes runtime endpoints atomically with owner-only permissions and deletes only the file it created.
   */
  static final class PublishedEndpointFile implements AutoCloseable {

    private static final Pattern SAFE_UNQUOTED_VALUE = Pattern.compile("^[A-Za-z0-9_./:@-]+$");
    private static final ConcurrentHashMap<Path, ReentrantLock> JVM_ENDPOINT_LOCKS = new ConcurrentHashMap<>();

    private final Path path;
    private Path publishedPath;
    private Path lockFile;
    private Object publishedFileKey;
    private boolean published;
    private boolean closed;

    PublishedEndpointFile(Path path) {
      this.path = path != null ? path.toAbsolutePath().normalize() : null;
    }

    synchronized void publish(LocalOzoneRuntime runtime, LocalOzoneClusterConfig config) throws IOException {
      if (path == null || closed) {
        return;
      }
      LocalOzoneCluster.validateEndpointFilePath(path, config.getDataDir());
      Path parent = path.getParent();
      if (parent != null) {
        Files.createDirectories(parent);
      }
      Path canonicalParent = parent != null ? parent.toRealPath() : Paths.get("").toRealPath();
      Path canonicalTarget = canonicalParent.resolve(path.getFileName());
      LocalOzoneCluster.validateEndpointFilePath(canonicalTarget, config.getDataDir());
      Path resolvedLockFile = canonicalParent.resolve("." + path.getFileName() + ".lock");

      String content = renderContent(runtime, config);
      withEndpointLock(resolvedLockFile, () -> {
        LocalOzoneCluster.validateEndpointFilePath(canonicalTarget, config.getDataDir());
        Path tempFile = createPrivateTempFile(canonicalParent);
        try {
          Files.write(tempFile, content.getBytes(StandardCharsets.UTF_8));
          Object movedFileKey = Files.readAttributes(tempFile, BasicFileAttributes.class,
              LinkOption.NOFOLLOW_LINKS).fileKey();
          boolean atomicMoveSucceeded = false;
          try {
            Files.move(tempFile, canonicalTarget,
                StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            atomicMoveSucceeded = true;
          } catch (AtomicMoveNotSupportedException ex) {
            Files.move(tempFile, canonicalTarget, StandardCopyOption.REPLACE_EXISTING);
          }
          lockFile = resolvedLockFile;
          publishedPath = canonicalTarget;
          // Only claim deletion ownership when atomic rename preserved a verifiable file key.
          publishedFileKey = atomicMoveSucceeded ? movedFileKey : null;
          published = true;
        } finally {
          Files.deleteIfExists(tempFile);
        }
      });
    }

    @Override
    public synchronized void close() throws IOException {
      closed = true;
      if (!published || publishedPath == null || publishedFileKey == null || lockFile == null) {
        published = false;
        return;
      }
      published = false;
      Object expectedKey = publishedFileKey;
      Path targetPath = publishedPath;
      Path activeLockFile = lockFile;
      withEndpointLock(activeLockFile, () -> {
        BasicFileAttributes current;
        try {
          current = Files.readAttributes(targetPath, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
        } catch (NoSuchFileException ignored) {
          return;
        }
        if (current.isSymbolicLink() || current.isDirectory()) {
          return;
        }
        if (expectedKey.equals(current.fileKey())) {
          Files.deleteIfExists(targetPath);
        }
      });
    }

    private static void withEndpointLock(Path lockPath, IoAction action) throws IOException {
      if (Files.isSymbolicLink(lockPath)) {
        throw new IOException("Endpoint lock file " + lockPath + " must not be a symbolic link.");
      }
      ReentrantLock jvmLock = JVM_ENDPOINT_LOCKS.computeIfAbsent(lockPath, ignored -> new ReentrantLock());
      jvmLock.lock();
      try (FileChannel channel = FileChannel.open(lockPath,
          StandardOpenOption.CREATE, StandardOpenOption.WRITE);
          FileLock ignored = channel.lock()) {
        if (lockPath.getFileSystem().supportedFileAttributeViews().contains("posix")) {
          try {
            Files.setPosixFilePermissions(lockPath, PosixFilePermissions.fromString("rw-------"));
          } catch (IOException ex) {
            LOG.debug("Unable to tighten permissions on endpoint lock file {}: {}", lockPath, ex.getMessage());
          }
        }
        action.run();
      } finally {
        jvmLock.unlock();
      }
    }

    @FunctionalInterface
    private interface IoAction {
      void run() throws IOException;
    }

    static Map<String, String> buildRuntimeEnvironment(LocalOzoneRuntime runtime, LocalOzoneClusterConfig config) {
      return buildEnvironment(runtime, config, false);
    }

    static Map<String, String> buildExecEnvironment(LocalOzoneRuntime runtime, LocalOzoneClusterConfig config) {
      return buildEnvironment(runtime, config, true);
    }

    private static Map<String, String> buildEnvironment(LocalOzoneRuntime runtime,
        LocalOzoneClusterConfig config, boolean forChildExec) {
      Map<String, String> env = new LinkedHashMap<>();
      env.put(forChildExec ? ENV_DATA_DIR : "DATA_DIR", config.getDataDir().toString());
      env.put("SCM_RPC", HddsUtils.getHostPortString(runtime.getDisplayHost(), runtime.getScmPort()));
      env.put("OM_RPC", HddsUtils.getHostPortString(runtime.getDisplayHost(), runtime.getOmPort()));
      env.put("OFS_URI", runtime.getOfsUri());
      if (config.isS3gEnabled()) {
        env.put("S3_ENDPOINT", runtime.getS3Endpoint());
        env.put("AWS_ENDPOINT_URL_S3", runtime.getS3Endpoint());
        String s3HealthEndpoint = runtime.getS3HealthEndpoint();
        if (s3HealthEndpoint != null && !s3HealthEndpoint.isEmpty()) {
          env.put("S3_HEALTH_ENDPOINT", s3HealthEndpoint);
        }
        env.put("AWS_ACCESS_KEY_ID", config.getS3AccessKey());
        env.put("AWS_SECRET_ACCESS_KEY", config.getS3SecretKey());
        env.put("AWS_REGION", config.getS3Region());
        if (forChildExec) {
          env.put("AWS_DEFAULT_REGION", config.getS3Region());
        }
      }
      if (config.isReconEnabled()) {
        env.put("RECON_ENDPOINT", runtime.getReconEndpoint());
      }
      return env;
    }

    static String renderContent(LocalOzoneRuntime runtime, LocalOzoneClusterConfig config) throws IOException {
      StringBuilder builder = new StringBuilder();
      for (Map.Entry<String, String> entry : buildRuntimeEnvironment(runtime, config).entrySet()) {
        appendEnv(builder, entry.getKey(), entry.getValue());
      }
      return builder.toString();
    }

    private static void appendEnv(StringBuilder builder, String key, String value) throws IOException {
      builder.append(key).append('=').append(formatEnvValue(key, value)).append('\n');
    }

    static String formatEnvValue(String key, String value) throws IOException {
      if (value == null) {
        throw new IOException("Endpoint file value for " + key + " must not be null.");
      }
      if (value.indexOf('\n') >= 0 || value.indexOf('\r') >= 0 || value.indexOf('\0') >= 0) {
        throw new IOException("Endpoint file value for " + key + " must not contain control characters.");
      }
      if (SAFE_UNQUOTED_VALUE.matcher(value).matches()) {
        return value;
      }
      StringBuilder escaped = new StringBuilder(value.length() + 4);
      escaped.append('"');
      for (int i = 0; i < value.length(); i++) {
        char c = value.charAt(i);
        if (c == '\\' || c == '"' || c == '$' || c == '`') {
          escaped.append('\\');
        }
        escaped.append(c);
      }
      escaped.append('"');
      return escaped.toString();
    }

    private static Path createPrivateTempFile(Path parent) throws IOException {
      if (parent != null && parent.getFileSystem().supportedFileAttributeViews().contains("posix")) {
        return Files.createTempFile(parent, ".ozone-local-endpoint-", ".tmp",
            PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
      }
      return Files.createTempFile(parent, ".ozone-local-endpoint-", ".tmp");
    }
  }
}
