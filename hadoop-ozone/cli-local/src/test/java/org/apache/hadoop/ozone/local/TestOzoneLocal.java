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
import static org.apache.hadoop.ozone.OzoneConfigKeys.OZONE_REPLICATION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.io.PrintWriter;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.attribute.PosixFilePermission;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hadoop.hdds.cli.GenericCli;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.ozone.test.GenericTestUtils.PrintStreamCapturer;
import org.apache.ozone.test.GenericTestUtils.SystemErrCapturer;
import org.apache.ozone.test.GenericTestUtils.SystemOutCapturer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.IDefaultValueProvider;
import picocli.CommandLine.Model.ArgSpec;
import picocli.CommandLine.Model.OptionSpec;
import picocli.CommandLine.Option;
import picocli.CommandLine.ParameterException;

/**
 * Tests for {@link OzoneLocal}.
 */
class TestOzoneLocal {

  @Test
  void localCommandMetadataIsPresentAndPublic() {
    Command command = OzoneLocal.class.getAnnotation(Command.class);

    assertNotNull(command);
    assertEquals("ozone local", command.name());
    assertFalse(command.hidden());
  }

  @Test
  void runCommandMetadataIsPresentAndPublic() {
    Command command = OzoneLocal.RunCommand.class.getAnnotation(Command.class);

    assertNotNull(command);
    assertEquals("run", command.name());
    assertFalse(command.hidden());
  }

  @Test
  void genericCliRegistersRunCommand() {
    OzoneLocal local = new OzoneLocal();

    assertTrue(local.getCmd().getSubcommands().containsKey("run"));
  }

  @Test
  void rootHelpListsRunCommand() throws Exception {
    OzoneLocal local = new OzoneLocal();
    CommandLine commandLine = local.getCmd();
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    ByteArrayOutputStream err = new ByteArrayOutputStream();
    commandLine.setOut(new PrintWriter(new OutputStreamWriter(out, UTF_8),
        true));
    commandLine.setErr(new PrintWriter(new OutputStreamWriter(err, UTF_8),
        true));

    int exitCode = local.execute(new String[] {"--help"});

    String help = out.toString(UTF_8.name());
    assertEquals(0, exitCode);
    assertTrue(help.contains("Usage: ozone local"));
    assertTrue(help.matches("(?s).*\\R\\s+run\\b.*"), help);
    assertEquals("", err.toString(UTF_8.name()));
  }

  @Test
  void runCommandStartsRuntimeAndPrintsStartupSummary() throws Exception {
    StubRuntime runtime = new StubRuntime("localhost", 9860, 9862, "http://localhost:9878");
    runtime.s3HealthEndpoint = "http://localhost:19878/health/ready";
    TestableRunCommand command = new TestableRunCommand(runtime);
    CommandLine commandLine = new CommandLine(command);
    CommandResult result = execute(commandLine);
    String text = result.out;
    assertEquals(0, result.exitCode);
    assertTrue(runtime.started);
    assertTrue(runtime.closed);
    assertTrue(text.contains("Local Ozone is running from"), text);
    assertTrue(text.contains("SCM RPC: localhost:9860"), text);
    assertTrue(text.contains("OM RPC: localhost:9862"), text);
    assertFalse(text.contains("Datanodes:"), text);
    assertTrue(text.contains("S3 endpoint: http://localhost:9878"), text);
    assertTrue(text.contains("S3 health: http://localhost:19878/health/ready"), text);
    assertTrue(text.contains("AWS_ACCESS_KEY_ID=" + LocalOzoneClusterConfig.LOCAL_S3_ACCESS_KEY), text);
    assertTrue(text.contains("AWS_SECRET_ACCESS_KEY=" + LocalOzoneClusterConfig.LOCAL_S3_SECRET_KEY), text);
    assertTrue(text.contains("AWS_REGION=" + LocalOzoneClusterConfig.LOCAL_S3_REGION), text);
    assertTrue(text.contains("AWS_ENDPOINT_URL_S3=http://localhost:9878"), text);
    assertTrue(text.contains("aws configure set default.s3.addressing_style path"), text);
    assertTrue(text.contains("Local S3 SigV4 authentication is enabled"), text);
    assertTrue(text.contains("Press Ctrl+C to stop."), text);
  }

  @Test
  void runCommandRedactsCustomSecretFromConsoleSummaryAndSupportsNoS3Auth(@TempDir Path tempDir) throws Exception {
    String canarySecret = "custom-canary-secret-xyz987";
    Path secretFile = tempDir.resolve("secret.txt");
    Files.writeString(secretFile, canarySecret + "\n", UTF_8);
    StubRuntime runtime = new StubRuntime("localhost", 9860, 9862, "http://localhost:9878");
    TestableRunCommand customCmd = new TestableRunCommand(runtime);
    CommandResult customResult = execute(new CommandLine(customCmd),
        "--access-key", "alice",
        "--secret-key-file", secretFile.toString(),
        "--region", "eu-central-1");
    assertEquals(0, customResult.exitCode);
    assertTrue(customResult.out.contains("AWS_ACCESS_KEY_ID=alice"), customResult.out);
    assertTrue(customResult.out.contains("AWS_SECRET_ACCESS_KEY=<configured>"), customResult.out);
    assertTrue(customResult.out.contains("AWS_REGION=eu-central-1"), customResult.out);
    assertFalse(customResult.out.contains(canarySecret), "Custom secret must never appear on stdout");

    TestableRunCommand noAuthCmd = new TestableRunCommand(runtime);
    CommandResult noAuthResult = execute(new CommandLine(noAuthCmd), "--no-s3-auth");
    assertEquals(0, noAuthResult.exitCode);
    assertTrue(noAuthResult.out.contains("Local S3 authentication is disabled"), noAuthResult.out);
  }

  @Test
  void runCommandBracketsIpv6HostInStartupSummary() throws Exception {
    StubRuntime runtime = new StubRuntime("::1", 9860, 9862, "http://[::1]:9878");
    CommandLine commandLine = new CommandLine(new TestableRunCommand(runtime));
    CommandResult result = execute(commandLine);

    assertEquals(0, result.exitCode);
    String text = result.out;
    assertTrue(text.contains("SCM RPC: [::1]:9860"), text);
    assertTrue(text.contains("OM RPC: [::1]:9862"), text);
  }

  @Test
  void runCommandPrintsReconEndpointWhenEnabled() throws Exception {
    StubRuntime runtime = new StubRuntime("localhost", 9860, 9862,
        "http://localhost:9878");
    runtime.reconEndpoint = "http://localhost:9888";
    TestableRunCommand command = new TestableRunCommand(runtime);
    CommandLine commandLine = new CommandLine(command);

    CommandResult result = execute(commandLine, "--recon");

    assertEquals(0, result.exitCode);
    String text = result.out;
    assertTrue(text.contains("Recon endpoint: http://localhost:9888"), text);
  }

  @Test
  void runCommandOmitsReconEndpointWhenDisabled() throws Exception {
    StubRuntime runtime = new StubRuntime("localhost", 9860, 9862,
        "http://localhost:9878");
    TestableRunCommand command = new TestableRunCommand(runtime);
    CommandLine commandLine = new CommandLine(command);

    CommandResult result = execute(commandLine);

    assertEquals(0, result.exitCode);
    assertFalse(result.out.contains("Recon endpoint:"));
  }

  @Test
  void runCommandOmitsS3SummaryWhenS3gDisabled() throws Exception {
    StubRuntime runtime = new StubRuntime("localhost", 9860, 9862, "");
    TestableRunCommand command = new TestableRunCommand(runtime);
    CommandLine commandLine = new CommandLine(command);

    CommandResult result = execute(commandLine, "--no-s3g");

    assertEquals(0, result.exitCode);
    String text = result.out;
    assertFalse(text.contains("S3 endpoint:"), text);
    assertFalse(text.contains("AWS_ACCESS_KEY_ID="), text);
    assertTrue(text.contains("Press Ctrl+C to stop."), text);
  }

  @Test
  void runCommandClosesRuntimeWhenStartupFails() {
    StubRuntime runtime = new StubRuntime("localhost", 9860, 9862, "");
    runtime.failStart = true;
    TestableRunCommand command = new TestableRunCommand(runtime);

    int exitCode = new CommandLine(command).execute();

    assertEquals(1, exitCode);
    assertTrue(runtime.closed);
  }

  @Test
  void runCommandPreservesStartupFailureAsTheCause() throws Exception {
    StubRuntime runtime = new StubRuntime("localhost", 9860, 9862, "");
    runtime.failStart = true;
    TestableRunCommand command = new TestableRunCommand(runtime);
    CommandLine commandLine = new CommandLine(command);
    commandLine.parseArgs();

    try (PrintStreamCapturer err = new SystemErrCapturer()) {
      Exception error = assertThrows(Exception.class, command::call);

      assertTrue(error.getCause() instanceof IllegalStateException, error.toString());
      assertEquals("startup failed", error.getCause().getMessage());
      assertEquals("", err.get());
    }
    assertTrue(runtime.closed);
  }

  /** Preemptive timeout: execute() otherwise blocks in awaitShutdown() until a JVM shutdown hook fires. */
  @Test
  void conflictingConfigReachesStderrThroughGenericCli(@TempDir Path dataDir) throws Exception {
    OzoneLocal ozoneLocal = new OzoneLocal();

    try (PrintStreamCapturer err = new SystemErrCapturer()) {
      int exitCode = assertTimeoutPreemptively(Duration.ofSeconds(30),
          () -> ozoneLocal.execute(new String[]{"-D", OZONE_REPLICATION + "=THREE",
              "run", "--data-dir", dataDir.toString()}));

      assertEquals(GenericCli.EXECUTION_ERROR_EXIT_CODE, exitCode);
      String[] lines = err.toString().trim().split("\n");
      assertEquals(2, lines.length, err.toString());
      assertTrue(lines[0].contains(OZONE_REPLICATION), lines[0]);
      assertTrue(lines[0].contains("THREE"), lines[0]);
      assertTrue(lines[1].contains("--verbose"), lines[1]);
    }
  }

  @Test
  void relativeDefaultNamedConfigFileCountsAsUserConfig(@TempDir Path tempDir) throws Exception {
    Path customConfig = tempDir.resolve("ozone-default.xml").toAbsolutePath();
    Files.write(customConfig, ("<configuration><property><name>" + OZONE_REPLICATION
        + "</name><value>THREE</value></property></configuration>").getBytes(UTF_8));
    Path relativeConfig = Paths.get("").toAbsolutePath().relativize(customConfig);
    OzoneLocal ozoneLocal = new OzoneLocal();

    ozoneLocal.getCmd().parseArgs("--conf", relativeConfig.toString(), "run");

    OzoneConfiguration seed = ozoneLocal.getOzoneConf();
    assertEquals("THREE", seed.get(OZONE_REPLICATION));
    String[] sources = seed.getPropertySources(OZONE_REPLICATION);
    String source = sources[sources.length - 1];
    assertEquals(customConfig.normalize().toString(), source);
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(
        tempDir.resolve("local-ozone")).build();

    IOException error = assertThrows(IOException.class, () -> {
      try (LocalOzoneCluster cluster = new LocalOzoneCluster(config, seed)) {
        cluster.prepareConfiguration();
      }
    });

    assertTrue(error.getMessage().contains(source), error.getMessage());
  }

  @Test
  void fileUriConfigPathLoadsTheNamedFile(@TempDir Path tempDir) throws Exception {
    Path customConfig = tempDir.resolve("my-ozone-site.xml").toAbsolutePath();
    Files.write(customConfig, ("<configuration><property><name>" + OZONE_REPLICATION
        + "</name><value>THREE</value></property></configuration>").getBytes(UTF_8));
    OzoneLocal ozoneLocal = new OzoneLocal();

    ozoneLocal.getCmd().parseArgs("--conf", customConfig.toUri().toString(), "run");

    assertEquals("THREE", ozoneLocal.getOzoneConf().get(OZONE_REPLICATION));
  }

  @Test
  void emptyConfigPathIsRejectedAtParse() {
    OzoneLocal ozoneLocal = new OzoneLocal();

    assertThrows(CommandLine.ParameterException.class,
        () -> ozoneLocal.getCmd().parseArgs("--conf", "", "run"));
  }

  @Test
  void startupFailureHintOnlySuggestsMissingDetail() {
    String noDetail = OzoneLocal.startupFailureHint(false, false);
    assertTrue(noDetail.contains("--loglevel INFO"), noDetail);
    assertTrue(noDetail.contains("--verbose"), noDetail);

    String logsEnabled = OzoneLocal.startupFailureHint(true, false);
    assertFalse(logsEnabled.contains("--loglevel INFO"), logsEnabled);
    assertTrue(logsEnabled.contains("--verbose"), logsEnabled);

    String verboseEnabled = OzoneLocal.startupFailureHint(false, true);
    assertTrue(verboseEnabled.contains("--loglevel INFO"), verboseEnabled);
    assertFalse(verboseEnabled.contains("--verbose"), verboseEnabled);

    assertNull(OzoneLocal.startupFailureHint(true, true));
  }

  @Test
  void runCommandOptionsUseEnvironmentDefaults() throws Exception {
    assertEnvDefault("dataDir", OzoneLocal.ENV_DATA_DIR,
        LocalOzoneClusterConfig.DEFAULT_DATA_DIR_VALUE);
    assertEnvDefault("formatMode", OzoneLocal.ENV_FORMAT,
        LocalOzoneClusterConfig.DEFAULT_FORMAT_MODE_VALUE);
    assertEnvDefault("datanodes", OzoneLocal.ENV_DATANODES,
        LocalOzoneClusterConfig.DEFAULT_DATANODES_VALUE);
    assertEnvDefault("host", OzoneLocal.ENV_HOST,
        LocalOzoneClusterConfig.DEFAULT_HOST);
    assertEquals("${env:" + OzoneLocal.ENV_BIND_HOST + "}",
        OzoneLocal.RunCommand.class.getDeclaredField("bindHost").getAnnotation(Option.class).defaultValue());
    assertEquals("${env:" + OzoneLocal.ENV_S3_BIND_HOST + "}",
        OzoneLocal.RunCommand.class.getDeclaredField("s3BindHost").getAnnotation(Option.class).defaultValue());
    assertEnvDefault("scmPort", OzoneLocal.ENV_SCM_PORT,
        LocalOzoneClusterConfig.DEFAULT_PORT_VALUE);
    assertEnvDefault("omPort", OzoneLocal.ENV_OM_PORT,
        LocalOzoneClusterConfig.DEFAULT_PORT_VALUE);
    assertEnvDefault("s3gEnabled", OzoneLocal.ENV_S3G_ENABLED,
        LocalOzoneClusterConfig.DEFAULT_S3G_ENABLED_VALUE);
    assertEnvDefault("s3gPort", OzoneLocal.ENV_S3G_PORT,
        LocalOzoneClusterConfig.DEFAULT_PORT_VALUE);
    assertEnvDefault("accessKey", OzoneLocal.ENV_ACCESS_KEY,
        LocalOzoneClusterConfig.LOCAL_S3_ACCESS_KEY);
    assertEnvDefault("region", OzoneLocal.ENV_REGION,
        LocalOzoneClusterConfig.LOCAL_S3_REGION);
    assertEnvDefault("s3AuthEnabled", OzoneLocal.ENV_S3_AUTH,
        LocalOzoneClusterConfig.DEFAULT_S3_AUTH_ENABLED_VALUE);
    assertEnvDefault("reconEnabled", OzoneLocal.ENV_RECON_ENABLED,
        LocalOzoneClusterConfig.DEFAULT_RECON_ENABLED_VALUE);
    assertEnvDefault("reconPort", OzoneLocal.ENV_RECON_PORT,
        LocalOzoneClusterConfig.DEFAULT_PORT_VALUE);
    assertEnvDefault("ephemeral", OzoneLocal.ENV_EPHEMERAL,
        LocalOzoneClusterConfig.DEFAULT_EPHEMERAL_VALUE);
    assertEquals("${env:" + OzoneLocal.ENV_DURABILITY + "}",
        OzoneLocal.RunCommand.class.getDeclaredField("durabilityMode").getAnnotation(Option.class).defaultValue());
    assertEnvDefault("startupTimeout", OzoneLocal.ENV_STARTUP_TIMEOUT,
        LocalOzoneClusterConfig.DEFAULT_STARTUP_TIMEOUT_VALUE);
    assertEquals("${env:" + OzoneLocal.ENV_ENDPOINT_FILE + "}",
        OzoneLocal.RunCommand.class.getDeclaredField("endpointFile").getAnnotation(Option.class).defaultValue());
  }

  @Test
  void resolveConfigSupportsMinioEnvFallbackWithOzonePrecedence() {
    OzoneLocal.RunCommand minioEnv = new OzoneLocal.RunCommand() {
      @Override
      String envValue(String name) {
        if (OzoneLocal.ENV_MINIO_ROOT_USER.equals(name)) {
          return "minioadmin";
        }
        if (OzoneLocal.ENV_MINIO_ROOT_PASSWORD.equals(name)) {
          return "miniosecret123";
        }
        return null;
      }
    };
    new CommandLine(minioEnv).setDefaultValueProvider(new RunCommandFallbackDefaults()).parseArgs();
    LocalOzoneClusterConfig fromMinio = minioEnv.resolveConfig();
    assertEquals("minioadmin", fromMinio.getS3AccessKey());
    assertEquals("miniosecret123", fromMinio.getS3SecretKey());
    assertTrue(fromMinio.isS3SecretKeyExplicit());

    OzoneLocal.RunCommand ozoneOverridesMinio = new OzoneLocal.RunCommand() {
      @Override
      String envValue(String name) {
        if (OzoneLocal.ENV_MINIO_ROOT_USER.equals(name)) {
          return "minioadmin";
        }
        if (OzoneLocal.ENV_MINIO_ROOT_PASSWORD.equals(name)) {
          return "miniosecret123";
        }
        if (OzoneLocal.ENV_SECRET_KEY.equals(name)) {
          return "ozone-secret-wins";
        }
        return null;
      }
    };
    new CommandLine(ozoneOverridesMinio).setDefaultValueProvider(new RunCommandFallbackDefaults())
        .parseArgs("--access-key", "cli-user");
    LocalOzoneClusterConfig overridden = ozoneOverridesMinio.resolveConfig();
    assertEquals("cli-user", overridden.getS3AccessKey());
    assertEquals("ozone-secret-wins", overridden.getS3SecretKey());

    OzoneLocal.RunCommand noAuthIgnoresMinioSecret = new OzoneLocal.RunCommand() {
      @Override
      String envValue(String name) {
        return OzoneLocal.ENV_MINIO_ROOT_PASSWORD.equals(name) ? "miniosecret123" : null;
      }
    };
    new CommandLine(noAuthIgnoresMinioSecret).setDefaultValueProvider(new RunCommandFallbackDefaults())
        .parseArgs("--no-s3-auth");
    assertFalse(noAuthIgnoresMinioSecret.resolveConfig().isS3AuthEnabled());

    // MinIO fallback is atomic: setting only one half fails clearly naming both variables.
    OzoneLocal.RunCommand minioUserOnly = new OzoneLocal.RunCommand() {
      @Override
      String envValue(String name) {
        return OzoneLocal.ENV_MINIO_ROOT_USER.equals(name) ? "minioadmin" : null;
      }
    };
    new CommandLine(minioUserOnly).setDefaultValueProvider(new RunCommandFallbackDefaults()).parseArgs();
    IllegalArgumentException userOnlyError = assertThrows(IllegalArgumentException.class, minioUserOnly::resolveConfig);
    assertTrue(userOnlyError.getMessage().contains(OzoneLocal.ENV_MINIO_ROOT_USER), userOnlyError.getMessage());
    assertTrue(userOnlyError.getMessage().contains(OzoneLocal.ENV_MINIO_ROOT_PASSWORD), userOnlyError.getMessage());

    OzoneLocal.RunCommand minioPasswordOnly = new OzoneLocal.RunCommand() {
      @Override
      String envValue(String name) {
        return OzoneLocal.ENV_MINIO_ROOT_PASSWORD.equals(name) ? "miniosecret123" : null;
      }
    };
    new CommandLine(minioPasswordOnly).setDefaultValueProvider(new RunCommandFallbackDefaults()).parseArgs();
    IllegalArgumentException passOnlyError =
        assertThrows(IllegalArgumentException.class, minioPasswordOnly::resolveConfig);
    assertTrue(passOnlyError.getMessage().contains(OzoneLocal.ENV_MINIO_ROOT_USER), passOnlyError.getMessage());
    assertTrue(passOnlyError.getMessage().contains(OzoneLocal.ENV_MINIO_ROOT_PASSWORD), passOnlyError.getMessage());

    // Any Ozone credential disables MinIO fallback rather than silently mixing halves.
    OzoneLocal.RunCommand ozoneAccessIgnoresMinioPassword = new OzoneLocal.RunCommand() {
      @Override
      String envValue(String name) {
        if (OzoneLocal.ENV_MINIO_ROOT_PASSWORD.equals(name)) {
          return "ambient-minio-secret";
        }
        return null;
      }
    };
    new CommandLine(ozoneAccessIgnoresMinioPassword).setDefaultValueProvider(new RunCommandFallbackDefaults())
        .parseArgs("--access-key", "ozone-only-user");
    LocalOzoneClusterConfig noMix = ozoneAccessIgnoresMinioPassword.resolveConfig();
    assertEquals("ozone-only-user", noMix.getS3AccessKey());
    assertEquals(LocalOzoneClusterConfig.LOCAL_S3_SECRET_KEY, noMix.getS3SecretKey());

    // Invalid MinIO credential names the offending environment variable.
    OzoneLocal.RunCommand badMinioUser = new OzoneLocal.RunCommand() {
      @Override
      String envValue(String name) {
        if (OzoneLocal.ENV_MINIO_ROOT_USER.equals(name)) {
          return "bad/minio/user";
        }
        if (OzoneLocal.ENV_MINIO_ROOT_PASSWORD.equals(name)) {
          return "miniosecret123";
        }
        return null;
      }
    };
    new CommandLine(badMinioUser).setDefaultValueProvider(new RunCommandFallbackDefaults()).parseArgs();
    IllegalArgumentException badUserError = assertThrows(IllegalArgumentException.class, badMinioUser::resolveConfig);
    assertTrue(badUserError.getMessage().contains(OzoneLocal.ENV_MINIO_ROOT_USER), badUserError.getMessage());
  }

  @Test
  void resolveConfigParsesBucketLayoutSpecsAndRejectsConflicts() {
    LocalOzoneClusterConfig config = resolve("--bucket", "warehouse:fso,raw:obs,plain,raw");
    assertEquals(Arrays.asList("warehouse", "raw", "plain"), config.getBuckets());
    assertEquals(LocalOzoneClusterConfig.BucketLayoutMode.FSO, config.getBucketSpecs().get(0).getLayout());
    assertEquals(LocalOzoneClusterConfig.BucketLayoutMode.OBS, config.getBucketSpecs().get(1).getLayout());
    assertEquals(LocalOzoneClusterConfig.BucketLayoutMode.DEFAULT, config.getBucketSpecs().get(2).getLayout());

    assertThrows(IllegalArgumentException.class, () -> resolve("--bucket", "data:obs", "--bucket", "data:fso"));
    assertThrows(IllegalArgumentException.class, () -> resolve("--bucket", "data", "--bucket", "data:fso"));
    assertThrows(IllegalArgumentException.class, () -> resolve("--bucket", "data:legacy"));
    assertThrows(IllegalArgumentException.class, () -> resolve("--bucket", "data:"));
  }

  @Test
  void execCommandRunsChildWithRuntimeEnvPropagatesExitCodeAndClosesRuntime(@TempDir Path tempDir) {
    StubRuntime runtime = new StubRuntime("127.0.0.1", 9860, 9862, "http://127.0.0.1:9878");
    runtime.s3HealthEndpoint = "http://127.0.0.1:9878/-/ready";
    AtomicReference<List<String>> capturedCmd = new AtomicReference<>();
    AtomicReference<Map<String, String>> capturedEnv = new AtomicReference<>();
    OzoneLocal.ExecCommand execCommand = new OzoneLocal.ExecCommand() {
      @Override
      LocalOzoneRuntime createRuntime(LocalOzoneClusterConfig config, OzoneConfiguration seedConfiguration) {
        return runtime;
      }

      @Override
      int runChildCommand(List<String> cmd, Map<String, String> env,
          AtomicReference<Process> activeChild, AtomicBoolean shutdownRequested) {
        capturedCmd.set(cmd);
        capturedEnv.set(env);
        return 7;
      }
    };
    CommandLine cli = new CommandLine(execCommand).setDefaultValueProvider(new RunCommandFallbackDefaults());
    CommandResult result = execute(cli,
        "--data-dir", tempDir.resolve("exec-data").toString(),
        "--bucket", "warehouse:fso",
        "--", "pytest", "-q");

    assertEquals(7, result.exitCode);
    assertEquals("", result.out, "exec must not pollute child stdout with interactive summary");
    assertTrue(runtime.started);
    assertTrue(runtime.closed);
    assertEquals(Arrays.asList("pytest", "-q"), capturedCmd.get());
    assertEquals("http://127.0.0.1:9878", capturedEnv.get().get("S3_ENDPOINT"));
    assertEquals("http://127.0.0.1:9878", capturedEnv.get().get("AWS_ENDPOINT_URL_S3"));
    assertEquals("http://127.0.0.1:9878/-/ready", capturedEnv.get().get("S3_HEALTH_ENDPOINT"));
    assertEquals(LocalOzoneClusterConfig.LOCAL_S3_REGION, capturedEnv.get().get("AWS_DEFAULT_REGION"));
    assertEquals("ofs://127.0.0.1:9862/s3v", capturedEnv.get().get("OFS_URI"));
    assertEquals("127.0.0.1:9862", capturedEnv.get().get("OM_RPC"));
    assertEquals("127.0.0.1:9860", capturedEnv.get().get("SCM_RPC"));
    assertEquals(tempDir.resolve("exec-data").toAbsolutePath().normalize().toString(),
        capturedEnv.get().get(OzoneLocal.ENV_DATA_DIR));
    assertFalse(capturedEnv.get().containsKey("DATA_DIR"),
        "exec must not clobber a child test suite's generic DATA_DIR env var");

    // Inherited CI session tokens are stripped whenever local AWS credentials are injected.
    Map<String, String> targetEnv = new HashMap<>();
    targetEnv.put("AWS_SESSION_TOKEN", "stale-ci-token");
    targetEnv.put("AWS_SECURITY_TOKEN", "stale-security-token");
    targetEnv.put("DATA_DIR", "/keep/user/data");
    OzoneLocal.ExecCommand.prepareChildEnvironment(targetEnv, capturedEnv.get());
    assertFalse(targetEnv.containsKey("AWS_SESSION_TOKEN"));
    assertFalse(targetEnv.containsKey("AWS_SECURITY_TOKEN"));
    assertEquals("/keep/user/data", targetEnv.get("DATA_DIR"));
    assertEquals(LocalOzoneClusterConfig.LOCAL_S3_REGION, targetEnv.get("AWS_DEFAULT_REGION"));
  }

  @Test
  void execThroughRootOzoneLocalPreservesRawChildFlagsAndAtFiles(@TempDir Path tempDir) throws Exception {
    Path atFile = tempDir.resolve("args.txt");
    Files.writeString(atFile, "--expanded-should-not-happen\n", UTF_8);
    StubRuntime runtime = new StubRuntime("127.0.0.1", 9860, 9862, "http://127.0.0.1:9878");
    AtomicReference<List<String>> capturedCmd = new AtomicReference<>();
    AtomicReference<LocalOzoneClusterConfig> capturedConfig = new AtomicReference<>();
    OzoneLocal.ExecCommand customExec = new OzoneLocal.ExecCommand() {
      @Override
      LocalOzoneRuntime createRuntime(LocalOzoneClusterConfig config, OzoneConfiguration seedConfiguration) {
        capturedConfig.set(config);
        return runtime;
      }

      @Override
      int runChildCommand(List<String> cmd, Map<String, String> env,
          AtomicReference<Process> activeChild, AtomicBoolean shutdownRequested) {
        capturedCmd.set(cmd);
        return 0;
      }
    };
    CommandLine.IFactory factory = new CommandLine.IFactory() {
      @Override
      public <K> K create(Class<K> cls) throws Exception {
        if (cls == OzoneLocal.ExecCommand.class) {
          return cls.cast(customExec);
        }
        return CommandLine.defaultFactory().create(cls);
      }
    };
    OzoneLocal local = new OzoneLocal(factory);

    try (PrintStreamCapturer err = new SystemErrCapturer()) {
      int code = local.execute(new String[] {
          "exec", "--ephemeral", "--", "ls", "-al", "@" + atFile
      });
      assertEquals(0, code);
      assertEquals(Arrays.asList("ls", "-al", "@" + atFile), capturedCmd.get());
      assertEquals("", err.toString(), "root GenericCli preprocessor must not rewrite child -al");
    }

    // Without '--', exec stops parsing Ozone options at the first positional child command.
    int codeNoSeparator = local.execute(new String[] {
        "exec", "--ephemeral", "--no-s3-auth",
        "aws", "s3api", "create-bucket", "--bucket", "child-bucket", "--region", "eu-west-1"
    });
    assertEquals(0, codeNoSeparator);
    assertTrue(capturedConfig.get().isEphemeral());
    assertFalse(capturedConfig.get().isS3AuthEnabled());
    assertTrue(capturedConfig.get().getBuckets().isEmpty());
    assertEquals(Arrays.asList("aws", "s3api", "create-bucket", "--bucket", "child-bucket", "--region", "eu-west-1"),
        capturedCmd.get());
  }

  @Test
  void execCommandSpawnsRealChildProcessAndForwardsExitCode(@TempDir Path tempDir) throws Exception {
    StubRuntime runtime = new StubRuntime("127.0.0.1", 9860, 9862, "http://127.0.0.1:9878");
    runtime.s3HealthEndpoint = "http://127.0.0.1:9878/-/ready";
    Path markerFile = tempDir.resolve("child-env.txt");
    OzoneLocal.ExecCommand execCommand = new OzoneLocal.ExecCommand() {
      @Override
      LocalOzoneRuntime createRuntime(LocalOzoneClusterConfig config, OzoneConfiguration seedConfiguration) {
        return runtime;
      }
    };
    CommandLine cli = new CommandLine(execCommand).setDefaultValueProvider(new RunCommandFallbackDefaults());
    CommandResult result = execute(cli,
        "--data-dir", tempDir.resolve("exec-real").toString(),
        "--", "/bin/sh", "-c",
        "printf '%s|%s' \"$S3_ENDPOINT\" \"$OFS_URI\" > \"" + markerFile + "\"; exit 3");

    assertEquals(3, result.exitCode);
    assertTrue(runtime.closed);
    assertEquals("http://127.0.0.1:9878|ofs://127.0.0.1:9862/s3v", Files.readString(markerFile, UTF_8));
  }

  @Test
  void resolveConfigResolvesDurabilityModeDefaultsAndOverrides() {
    assertEquals(LocalOzoneClusterConfig.DurabilityMode.STANDARD, resolve().getDurabilityMode());
    assertEquals(LocalOzoneClusterConfig.DurabilityMode.RELAXED, resolve("--ephemeral").getDurabilityMode());
    assertEquals(LocalOzoneClusterConfig.DurabilityMode.STANDARD,
        resolve("--ephemeral", "--durability", "standard").getDurabilityMode());
    assertEquals(LocalOzoneClusterConfig.DurabilityMode.RELAXED,
        resolve("--durability", "relaxed").getDurabilityMode());

    OzoneLocal.RunCommand bad = new OzoneLocal.RunCommand();
    assertThrows(CommandLine.ParameterException.class,
        () -> new CommandLine(bad).parseArgs("--durability", "turbo"));
  }

  @Test
  void resolveConfigSupportsSeparateS3BindHostAndFallsBackToBindHost() {
    LocalOzoneClusterConfig defaultConfig = resolve("--bind-host", "127.0.0.1");
    assertEquals("127.0.0.1", defaultConfig.getBindHost());
    assertEquals("127.0.0.1", defaultConfig.getS3BindHost());

    LocalOzoneClusterConfig splitConfig = resolve("--bind-host", "127.0.0.1", "--s3-bind-host", "0.0.0.0");
    assertEquals("127.0.0.1", splitConfig.getBindHost());
    assertEquals("0.0.0.0", splitConfig.getS3BindHost());
  }

  @Test
  void resolveConfigParsesBucketsFromCliAndEnvWithCliPrecedence() {
    LocalOzoneClusterConfig fromCli = resolve("--bucket", "app-data", "--bucket", "logs,app-data");
    assertEquals(Arrays.asList("app-data", "logs"), fromCli.getBuckets());

    OzoneLocal.RunCommand envCommand = new OzoneLocal.RunCommand() {
      @Override
      String envValue(String name) {
        return OzoneLocal.ENV_BUCKETS.equals(name) ? "env-one, env-two, env-one" : null;
      }
    };
    new CommandLine(envCommand).setDefaultValueProvider(new RunCommandFallbackDefaults()).parseArgs();
    assertEquals(Arrays.asList("env-one", "env-two"), envCommand.resolveConfig().getBuckets());

    OzoneLocal.RunCommand overrideCommand = new OzoneLocal.RunCommand() {
      @Override
      String envValue(String name) {
        return OzoneLocal.ENV_BUCKETS.equals(name) ? "env-one,env-two" : null;
      }
    };
    new CommandLine(overrideCommand).setDefaultValueProvider(new RunCommandFallbackDefaults())
        .parseArgs("--bucket", "cli-only");
    assertEquals(Collections.singletonList("cli-only"), overrideCommand.resolveConfig().getBuckets());
  }

  @Test
  void resolveConfigRejectsInvalidBucketAndEndpointFileOptions() {
    assertConfigError("--bucket", "", "must not be empty");
    assertConfigError("--bucket", "app-data,,logs", "must not be empty");
    assertConfigError("--bucket", "app-data,", "must not be empty");
    assertConfigError("--bucket", "Bad_Bucket", "Invalid bucket name");
    assertConfigError("--endpoint-file", "", "must not be empty");

    OzoneLocal.RunCommand trailingEnvCommand = new OzoneLocal.RunCommand() {
      @Override
      String envValue(String name) {
        return OzoneLocal.ENV_BUCKETS.equals(name) ? "app-data," : null;
      }
    };
    new CommandLine(trailingEnvCommand).setDefaultValueProvider(new RunCommandFallbackDefaults()).parseArgs();
    IllegalArgumentException envError = assertThrows(IllegalArgumentException.class,
        trailingEnvCommand::resolveConfig);
    assertTrue(envError.getMessage().contains("must not be empty"), envError.getMessage());

    OzoneLocal.RunCommand noS3g = new OzoneLocal.RunCommand();
    new CommandLine(noS3g).parseArgs("--no-s3g", "--bucket", "app-data");
    IllegalArgumentException s3Error = assertThrows(IllegalArgumentException.class, noS3g::resolveConfig);
    assertTrue(s3Error.getMessage().contains("S3 Gateway"), s3Error.getMessage());
  }

  @Test
  void resolveConfigHandlesS3AuthCredentialsAndValidation(@TempDir Path tempDir) throws Exception {
    LocalOzoneClusterConfig defaults = resolve();
    assertTrue(defaults.isS3AuthEnabled());
    assertEquals(LocalOzoneClusterConfig.LOCAL_S3_ACCESS_KEY, defaults.getS3AccessKey());
    assertEquals(LocalOzoneClusterConfig.LOCAL_S3_SECRET_KEY, defaults.getS3SecretKey());
    assertEquals(LocalOzoneClusterConfig.LOCAL_S3_REGION, defaults.getS3Region());
    assertFalse(defaults.isS3SecretKeyExplicit());

    Path secretFile = tempDir.resolve("s3.secret");
    Files.writeString(secretFile, "  keep-spaces-secret  \r\n", UTF_8);
    LocalOzoneClusterConfig fromFile = resolve(
        "--access-key", "ci_user-1.0",
        "--secret-key-file", secretFile.toString(),
        "--region", "ap-northeast-1");
    assertEquals("ci_user-1.0", fromFile.getS3AccessKey());
    assertEquals("  keep-spaces-secret  ", fromFile.getS3SecretKey());
    assertEquals("ap-northeast-1", fromFile.getS3Region());
    assertTrue(fromFile.isS3SecretKeyExplicit());

    assertConfigError("--access-key", "bad/key", "access key");
    assertConfigError("--region", "US_EAST_1", "region");
    assertConfigError("--secret-key", "bad\nsecret", "control characters");

    OzoneLocal.RunCommand bothSecrets = new OzoneLocal.RunCommand();
    new CommandLine(bothSecrets).setDefaultValueProvider(new RunCommandFallbackDefaults())
        .parseArgs("--secret-key", "a", "--secret-key-file", secretFile.toString());
    assertThrows(IllegalArgumentException.class, bothSecrets::resolveConfig);

    OzoneLocal.RunCommand secretWithNoAuth = new OzoneLocal.RunCommand();
    new CommandLine(secretWithNoAuth).setDefaultValueProvider(new RunCommandFallbackDefaults())
        .parseArgs("--no-s3-auth", "--secret-key", "a");
    assertThrows(IllegalArgumentException.class, secretWithNoAuth::resolveConfig);

    // Inherited env secret variables are ignored when --no-s3-auth or --no-s3g is explicitly requested.
    OzoneLocal.RunCommand noAuthWithEnvSecret = new OzoneLocal.RunCommand() {
      @Override
      String envValue(String name) {
        return OzoneLocal.ENV_SECRET_KEY.equals(name) ? "exported-secret" : null;
      }
    };
    new CommandLine(noAuthWithEnvSecret).setDefaultValueProvider(new RunCommandFallbackDefaults())
        .parseArgs("--no-s3-auth");
    assertFalse(noAuthWithEnvSecret.resolveConfig().isS3AuthEnabled());

    OzoneLocal.RunCommand noS3gWithMissingEnvFile = new OzoneLocal.RunCommand() {
      @Override
      String envValue(String name) {
        return OzoneLocal.ENV_SECRET_KEY_FILE.equals(name)
            ? tempDir.resolve("missing-secret-file").toString() : null;
      }
    };
    new CommandLine(noS3gWithMissingEnvFile).setDefaultValueProvider(new RunCommandFallbackDefaults())
        .parseArgs("--no-s3g");
    assertFalse(noS3gWithMissingEnvFile.resolveConfig().isS3gEnabled());

    OzoneLocal.RunCommand envSecretCmd = new OzoneLocal.RunCommand() {
      @Override
      String envValue(String name) {
        return OzoneLocal.ENV_SECRET_KEY.equals(name) ? "env-secret-value" : null;
      }
    };
    new CommandLine(envSecretCmd).setDefaultValueProvider(new RunCommandFallbackDefaults()).parseArgs();
    LocalOzoneClusterConfig envConfig = envSecretCmd.resolveConfig();
    assertEquals("env-secret-value", envConfig.getS3SecretKey());
    assertTrue(envConfig.isS3SecretKeyExplicit());
  }

  @Test
  void runCommandPublishesAndCleansUpEndpointFile(@TempDir Path tempDir) throws Exception {
    Path endpointFile = tempDir.resolve("nested/local.env");
    StubRuntime runtime = new StubRuntime("127.0.0.1", 9860, 9862, "http://127.0.0.1:9878");
    runtime.s3HealthEndpoint = "http://127.0.0.1:19878/health/ready";
    runtime.reconEndpoint = "http://127.0.0.1:9888";
    AtomicReference<String> observedContent = new AtomicReference<>();
    AtomicReference<Set<PosixFilePermission>> observedPerms = new AtomicReference<>();
    TestableRunCommand command = new TestableRunCommand(runtime, () -> {
      observedContent.set(Files.readString(endpointFile, UTF_8));
      if (endpointFile.getFileSystem().supportedFileAttributeViews().contains("posix")) {
        observedPerms.set(Files.getPosixFilePermissions(endpointFile));
      }
    });

    CommandResult result = execute(new CommandLine(command),
        "--data-dir", tempDir.resolve("data").toString(),
        "--recon",
        "--endpoint-file", endpointFile.toString());

    assertEquals(0, result.exitCode);
    String content = observedContent.get();
    assertNotNull(content);
    assertTrue(content.contains("S3_ENDPOINT=http://127.0.0.1:9878\n"), content);
    assertTrue(content.contains("AWS_ENDPOINT_URL_S3=http://127.0.0.1:9878\n"), content);
    assertTrue(content.contains("S3_HEALTH_ENDPOINT=http://127.0.0.1:19878/health/ready\n"), content);
    assertTrue(content.contains("AWS_ACCESS_KEY_ID="
        + LocalOzoneClusterConfig.LOCAL_S3_ACCESS_KEY + "\n"), content);
    assertTrue(content.contains("AWS_SECRET_ACCESS_KEY="
        + LocalOzoneClusterConfig.LOCAL_S3_SECRET_KEY + "\n"), content);
    assertTrue(content.contains("AWS_REGION=" + LocalOzoneClusterConfig.LOCAL_S3_REGION + "\n"), content);
    assertTrue(content.contains("SCM_RPC=127.0.0.1:9860\n"), content);
    assertTrue(content.contains("OM_RPC=127.0.0.1:9862\n"), content);
    assertTrue(content.contains("OFS_URI=ofs://127.0.0.1:9862/s3v\n"), content);
    assertTrue(content.contains("RECON_ENDPOINT=http://127.0.0.1:9888\n"), content);
    if (observedPerms.get() != null) {
      assertEquals(Set.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE), observedPerms.get());
    }
    assertFalse(Files.exists(endpointFile), "endpoint file owned by this run must be deleted on close");
  }

  @Test
  void publishedEndpointFileEscapesSpecialValuesAndPreservesExternalReplacement(@TempDir Path tempDir)
      throws Exception {
    assertEquals("http://127.0.0.1:9878",
        OzoneLocal.PublishedEndpointFile.formatEnvValue("S3_ENDPOINT", "http://127.0.0.1:9878"));
    assertEquals("\"/tmp/my dir/\\$a\\\"b\"",
        OzoneLocal.PublishedEndpointFile.formatEnvValue("DATA_DIR", "/tmp/my dir/$a\"b"));
    assertEquals("\"http://[::1]:9878\"",
        OzoneLocal.PublishedEndpointFile.formatEnvValue("S3_ENDPOINT", "http://[::1]:9878"));
    assertThrows(IOException.class,
        () -> OzoneLocal.PublishedEndpointFile.formatEnvValue("DATA_DIR", "line1\nline2"));

    Path endpointFile = tempDir.resolve("replaced.env");
    StubRuntime runtime = new StubRuntime("127.0.0.1", 9860, 9862, "http://127.0.0.1:9878");
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(tempDir.resolve("data"))
        .setEndpointFile(endpointFile)
        .build();
    try (OzoneLocal.PublishedEndpointFile first = new OzoneLocal.PublishedEndpointFile(endpointFile)) {
      first.publish(runtime, config);
      assertTrue(Files.exists(endpointFile));
      try (OzoneLocal.PublishedEndpointFile second = new OzoneLocal.PublishedEndpointFile(endpointFile)) {
        StubRuntime replacementRuntime = new StubRuntime("127.0.0.1", 9960, 9962, "http://127.0.0.1:9978");
        second.publish(replacementRuntime, config);
        first.close();
        assertTrue(Files.exists(endpointFile), "closing first must not delete a file replaced by second");
        assertTrue(Files.readString(endpointFile, UTF_8).contains("S3_ENDPOINT=http://127.0.0.1:9978\n"));
      }
      assertFalse(Files.exists(endpointFile), "closing second must delete the file it published");
    }
  }

  @Test
  void publishedEndpointFileDoesNotPublishAfterClose(@TempDir Path tempDir) throws Exception {
    Path endpointFile = tempDir.resolve("closed-before-publish.env");
    StubRuntime runtime = new StubRuntime("127.0.0.1", 9860, 9862, "http://127.0.0.1:9878");
    LocalOzoneClusterConfig config = LocalOzoneClusterConfig.builder(tempDir.resolve("data"))
        .setEndpointFile(endpointFile)
        .build();
    OzoneLocal.PublishedEndpointFile published = new OzoneLocal.PublishedEndpointFile(endpointFile);
    published.close();
    published.publish(runtime, config);
    assertFalse(Files.exists(endpointFile));
  }

  @Test
  void resolveConfigUsesPicocliDefaults() {
    LocalOzoneClusterConfig config = resolveWithFallbackDefaults();

    assertEquals(LocalOzoneClusterConfig.DEFAULT_DATA_DIR,
        config.getDataDir());
    assertEquals(LocalOzoneClusterConfig.FormatMode.IF_NEEDED,
        config.getFormatMode());
    assertEquals(1, config.getDatanodes());
    assertEquals("127.0.0.1", config.getHost());
    assertEquals("127.0.0.1", config.getBindHost());
    assertEquals(0, config.getScmPort());
    assertEquals(0, config.getOmPort());
    assertEquals(0, config.getS3gPort());
    assertTrue(config.isS3gEnabled());
    assertEquals(0, config.getReconPort());
    assertFalse(config.isReconEnabled());
    assertFalse(config.isEphemeral());
    assertEquals(Duration.ofMinutes(2), config.getStartupTimeout());
  }

  @Test
  void resolveConfigBindsToHostWithoutBindHost() {
    assertEquals("cli-host", resolve("--host", "cli-host").getBindHost());
  }

  @Test
  void resolveConfigUsesCliOverrides() {
    LocalOzoneClusterConfig config = resolve(
        "--data-dir", "target/cli-local",
        "--format", "always",
        "--datanodes", "3",
        "--host", "cli-host",
        "--bind-host", "0.0.0.0",
        "--scm-port", "200",
        "--om-port", "201",
        "--s3g-port", "202",
        "--no-s3g",
        "--recon-port", "203",
        "--recon",
        "--ephemeral",
        "--startup-timeout", "45s");

    assertEquals(Paths.get("target/cli-local").toAbsolutePath().normalize(),
        config.getDataDir());
    assertEquals(LocalOzoneClusterConfig.FormatMode.ALWAYS,
        config.getFormatMode());
    assertEquals(3, config.getDatanodes());
    assertEquals("cli-host", config.getHost());
    assertEquals("0.0.0.0", config.getBindHost());
    assertEquals(200, config.getScmPort());
    assertEquals(201, config.getOmPort());
    assertEquals(202, config.getS3gPort());
    assertFalse(config.isS3gEnabled());
    assertEquals(203, config.getReconPort());
    assertTrue(config.isReconEnabled());
    assertTrue(config.isEphemeral());
    assertEquals(Duration.ofSeconds(45), config.getStartupTimeout());
  }

  @Test
  void resolveConfigParsesIsoStartupTimeout() {
    LocalOzoneClusterConfig config = resolve("--startup-timeout", "PT45S");

    assertEquals(Duration.ofSeconds(45), config.getStartupTimeout());
  }

  @Test
  void resolveConfigAllowsS3gAndEphemeralToBeNegated() {
    LocalOzoneClusterConfig config = resolve("--s3g", "--no-ephemeral");

    assertTrue(config.isS3gEnabled());
    assertFalse(config.isEphemeral());
  }

  @Test
  void resolveConfigUsesIsolatedTempDirForEphemeralWithoutDataDir() {
    LocalOzoneClusterConfig first = resolveWithFallbackDefaults("--ephemeral");
    LocalOzoneClusterConfig second = resolveWithFallbackDefaults("--ephemeral");

    assertTrue(first.isEphemeral());
    assertThat(first.getDataDir()).isNotEqualTo(LocalOzoneClusterConfig.DEFAULT_DATA_DIR);
    assertThat(first.getDataDir()).isNotEqualTo(second.getDataDir());
  }

  @Test
  void resolveConfigAllowsReconToBeNegated() {
    LocalOzoneClusterConfig config = resolve("--no-recon");

    assertFalse(config.isReconEnabled());
  }

  @Test
  void resolveConfigRejectsInvalidReconPort() {
    assertConfigError("--recon-port", "65536", "--recon-port");
  }

  @Test
  void resolveConfigRejectsInvalidFormat() {
    assertParseError("--format", "sometimes", "sometimes");
  }

  @Test
  void resolveConfigRejectsInvalidInteger() {
    assertParseError("--datanodes", "two", "--datanodes");
  }

  @Test
  void resolveConfigRejectsInvalidPort() {
    assertConfigError("--scm-port", "65536", "--scm-port");
  }

  @Test
  void resolveConfigRejectsDatanodeCountBelowOne() {
    assertConfigError("--datanodes", "0", "--datanodes");
  }

  @Test
  void resolveConfigRejectsInvalidDuration() {
    assertParseError("--startup-timeout", "forever", "Invalid duration 'forever'");
  }

  @Test
  void resolveConfigRejectsNonPositiveDuration() {
    assertConfigError("--startup-timeout", "0s", "--startup-timeout");
  }

  /** Without the unit check "120" parsed as 120 milliseconds; the quotes are asserted because "120s" is in the hint. */
  @Test
  void resolveConfigRejectsDurationWithoutTimeUnit() {
    assertParseError("--startup-timeout", "120", "Missing time unit in '120'");
  }

  @Test
  void resolveConfigAcceptsHadoopStyleMinutes() {
    assertEquals(Duration.ofMinutes(2), resolve("--startup-timeout", "2m")
        .getStartupTimeout());
  }

  @Test
  void resolveConfigRejectsInvalidPath() {
    assertParseError("--data-dir", "\0", "--data-dir");
  }

  @Test
  void legacyWithoutS3gOptionIsNotAccepted() {
    assertParseError("--without-s3g", "--without-s3g");
  }

  @Test
  void genericCliErrorOutputIncludesOffendingConfigSource()
      throws Exception {
    OzoneLocal local = new OzoneLocal();

    CommandResult result = execute(local.getCmd(), "run", "--datanodes", "0");

    assertThat(result.exitCode).isNotZero();
    assertThat(result.err).contains("--datanodes");
  }

  @Test
  void resolveConfigHandlesCorsDefaultsExplicitOriginsAndConflicts() throws Exception {
    assertEnvDefault("corsEnabled", OzoneLocal.ENV_CORS, LocalOzoneClusterConfig.DEFAULT_CORS_ENABLED_VALUE);

    LocalOzoneClusterConfig defaultAuth = resolveWithFallbackDefaults();
    assertEquals(LocalOzoneClusterConfig.CorsMode.DEFAULT, defaultAuth.getCorsMode());
    assertTrue(defaultAuth.resolveS3CorsPolicy().isLoopbackOnly());

    LocalOzoneClusterConfig defaultNoAuth = resolveWithFallbackDefaults("--no-s3-auth");
    assertEquals(LocalOzoneClusterConfig.CorsMode.DEFAULT, defaultNoAuth.getCorsMode());
    assertNull(defaultNoAuth.resolveS3CorsPolicy());

    LocalOzoneClusterConfig explicitNoAuth = resolveWithFallbackDefaults(
        "--no-s3-auth", "--cors-origin", "http://app.local:80,https://studio.local:8443",
        "--cors-origin", "http://app.local");
    assertEquals(LocalOzoneClusterConfig.CorsMode.EXPLICIT, explicitNoAuth.getCorsMode());
    assertEquals(List.of("http://app.local", "https://studio.local:8443"), explicitNoAuth.getCorsOrigins());
    assertEquals("http://app.local", explicitNoAuth.resolveS3CorsPolicy().resolveAllowOrigin("http://app.local"));

    LocalOzoneClusterConfig wildcard = resolveWithFallbackDefaults("--cors-origin", "*");
    assertTrue(wildcard.resolveS3CorsPolicy().isWildcard());

    LocalOzoneClusterConfig disabled = resolveWithFallbackDefaults("--no-cors");
    assertEquals(LocalOzoneClusterConfig.CorsMode.DISABLED, disabled.getCorsMode());
    assertNull(disabled.resolveS3CorsPolicy());

    // Environment variable OZONE_LOCAL_CORS_ORIGINS applies by default, and CLI --no-cors overrides it.
    OzoneLocal.RunCommand envCmd = new OzoneLocal.RunCommand() {
      @Override
      String envValue(String name) {
        return OzoneLocal.ENV_CORS_ORIGINS.equals(name) ? "http://localhost:5173, https://dev.local" : null;
      }
    };
    new CommandLine(envCmd).setDefaultValueProvider(new RunCommandFallbackDefaults()).parseArgs();
    LocalOzoneClusterConfig envConfig = envCmd.resolveConfig();
    assertEquals(LocalOzoneClusterConfig.CorsMode.EXPLICIT, envConfig.getCorsMode());
    assertEquals(List.of("http://localhost:5173", "https://dev.local"), envConfig.getCorsOrigins());

    OzoneLocal.RunCommand overrideCmd = new OzoneLocal.RunCommand() {
      @Override
      String envValue(String name) {
        return OzoneLocal.ENV_CORS_ORIGINS.equals(name) ? "http://localhost:5173" : null;
      }
    };
    new CommandLine(overrideCmd).setDefaultValueProvider(new RunCommandFallbackDefaults()).parseArgs("--no-cors");
    assertEquals(LocalOzoneClusterConfig.CorsMode.DISABLED, overrideCmd.resolveConfig().getCorsMode());

    assertThrows(IllegalArgumentException.class,
        () -> resolveWithFallbackDefaults("--no-cors", "--cors-origin", "http://localhost:3000"));
    assertThrows(IllegalArgumentException.class,
        () -> resolveWithFallbackDefaults("--no-s3g", "--cors-origin", "http://localhost:3000"));
    assertThrows(IllegalArgumentException.class,
        () -> resolveWithFallbackDefaults("--cors-origin", "http://localhost:3000/path"));
    assertThrows(IllegalArgumentException.class,
        () -> resolveWithFallbackDefaults("--cors-origin", ""));
  }

  private static LocalOzoneClusterConfig resolve(String... args) {
    OzoneLocal.RunCommand command = new OzoneLocal.RunCommand();
    new CommandLine(command).parseArgs(args);
    return command.resolveConfig();
  }

  private static LocalOzoneClusterConfig resolveWithFallbackDefaults(
      String... args) {
    OzoneLocal.RunCommand command = new OzoneLocal.RunCommand() {
      @Override
      String envValue(String name) {
        return null;
      }
    };
    new CommandLine(command)
        .setDefaultValueProvider(new RunCommandFallbackDefaults())
        .parseArgs(args);
    return command.resolveConfig();
  }

  private static void assertConfigError(String option, String value,
      String expectedMessage) {
    OzoneLocal.RunCommand command = new OzoneLocal.RunCommand();
    new CommandLine(command).parseArgs(option, value);

    IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
        command::resolveConfig);

    assertTrue(error.getMessage().contains(expectedMessage),
        error.getMessage());
  }

  private static void assertParseError(String option,
      String expectedMessage) {
    OzoneLocal.RunCommand command = new OzoneLocal.RunCommand();
    ParameterException error = assertThrows(ParameterException.class,
        () -> new CommandLine(command).parseArgs(option));

    assertTrue(error.getMessage().contains(expectedMessage),
        error.getMessage());
  }

  private static void assertParseError(String option, String value,
      String expectedMessage) {
    OzoneLocal.RunCommand command = new OzoneLocal.RunCommand();
    ParameterException error = assertThrows(ParameterException.class,
        () -> new CommandLine(command).parseArgs(option, value));

    assertTrue(error.getMessage().contains(expectedMessage),
        error.getMessage());
  }

  private static void assertEnvDefault(String fieldName,
      String environmentVariable, String fallback) throws Exception {
    Field field = OzoneLocal.RunCommand.class.getDeclaredField(fieldName);
    String defaultValue = field.getAnnotation(Option.class).defaultValue();

    assertEquals("${env:" + environmentVariable + ":-" + fallback + "}",
        defaultValue);
  }

  private static final class TestableRunCommand extends OzoneLocal.RunCommand {

    private final LocalOzoneRuntime runtime;
    private final CheckedRunnable afterReady;

    private TestableRunCommand(LocalOzoneRuntime runtime) {
      this(runtime, () -> { });
    }

    private TestableRunCommand(LocalOzoneRuntime runtime, CheckedRunnable afterReady) {
      this.runtime = runtime;
      this.afterReady = afterReady;
    }

    @Override
    LocalOzoneRuntime createRuntime(LocalOzoneClusterConfig config, OzoneConfiguration seedConfiguration) {
      return runtime;
    }

    @Override
    void awaitShutdown(LocalOzoneRuntime localRuntime, OzoneLocal.PublishedEndpointFile publishedEndpointFile,
        CheckedRunnable onReady) throws Exception {
      onReady.run();
      afterReady.run();
      // Return immediately instead of blocking until JVM shutdown.
    }
  }

  private static final class StubRuntime implements LocalOzoneRuntime {

    private final String displayHost;
    private final int scmPort;
    private final int omPort;
    private final String s3Endpoint;
    private String s3HealthEndpoint = "";
    private String reconEndpoint = "";
    private boolean failStart;
    private boolean started;
    private boolean closed;

    private StubRuntime(String displayHost, int scmPort, int omPort, String s3Endpoint) {
      this.displayHost = displayHost;
      this.scmPort = scmPort;
      this.omPort = omPort;
      this.s3Endpoint = s3Endpoint;
    }

    @Override
    public void start() {
      if (failStart) {
        throw new IllegalStateException("startup failed");
      }
      started = true;
    }

    @Override
    public String getDisplayHost() {
      return displayHost;
    }

    @Override
    public int getScmPort() {
      return scmPort;
    }

    @Override
    public int getOmPort() {
      return omPort;
    }

    @Override
    public int getS3gPort() {
      return 0;
    }

    @Override
    public String getS3Endpoint() {
      return s3Endpoint;
    }

    @Override
    public String getS3HealthEndpoint() {
      return s3HealthEndpoint;
    }

    @Override
    public int getReconPort() {
      return 0;
    }

    @Override
    public String getReconEndpoint() {
      return reconEndpoint;
    }

    @Override
    public void close() {
      closed = true;
    }
  }

  private static final class RunCommandFallbackDefaults
      implements IDefaultValueProvider {

    @Override
    public String defaultValue(ArgSpec argSpec) {
      if (!(argSpec instanceof OptionSpec)) {
        return null;
      }
      String option = ((OptionSpec) argSpec).longestName();
      if ("--data-dir".equals(option)) {
        return LocalOzoneClusterConfig.DEFAULT_DATA_DIR_VALUE;
      } else if ("--format".equals(option)) {
        return LocalOzoneClusterConfig.DEFAULT_FORMAT_MODE_VALUE;
      } else if ("--datanodes".equals(option)) {
        return LocalOzoneClusterConfig.DEFAULT_DATANODES_VALUE;
      } else if ("--host".equals(option)) {
        return LocalOzoneClusterConfig.DEFAULT_HOST;
      } else if ("--scm-port".equals(option)
          || "--om-port".equals(option)
          || "--s3g-port".equals(option)) {
        return LocalOzoneClusterConfig.DEFAULT_PORT_VALUE;
      } else if ("--recon-port".equals(option)) {
        return LocalOzoneClusterConfig.DEFAULT_PORT_VALUE;
      } else if ("--s3g".equals(option)) {
        return LocalOzoneClusterConfig.DEFAULT_S3G_ENABLED_VALUE;
      } else if ("--access-key".equals(option)) {
        return LocalOzoneClusterConfig.LOCAL_S3_ACCESS_KEY;
      } else if ("--region".equals(option)) {
        return LocalOzoneClusterConfig.LOCAL_S3_REGION;
      } else if ("--s3-auth".equals(option)) {
        return LocalOzoneClusterConfig.DEFAULT_S3_AUTH_ENABLED_VALUE;
      } else if ("--cors".equals(option)) {
        return LocalOzoneClusterConfig.DEFAULT_CORS_ENABLED_VALUE;
      } else if ("--recon".equals(option)) {
        return LocalOzoneClusterConfig.DEFAULT_RECON_ENABLED_VALUE;
      } else if ("--ephemeral".equals(option)) {
        return LocalOzoneClusterConfig.DEFAULT_EPHEMERAL_VALUE;
      } else if ("--startup-timeout".equals(option)) {
        return LocalOzoneClusterConfig.DEFAULT_STARTUP_TIMEOUT_VALUE;
      }
      return null;
    }
  }

  private CommandResult execute(CommandLine cmd, String... args) {
    try (PrintStreamCapturer out = new SystemOutCapturer();
        PrintStreamCapturer err = new SystemErrCapturer()) {
      return new CommandResult(cmd.execute(args), out.toString(), err.toString());
    }
  }

  private record CommandResult(int exitCode, String out, String err) { }
}
