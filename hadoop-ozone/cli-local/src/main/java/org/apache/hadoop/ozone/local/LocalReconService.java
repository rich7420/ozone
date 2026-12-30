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

import static org.apache.hadoop.ozone.recon.ReconServerConfigKeys.OZONE_RECON_DB_DIR;
import static org.apache.hadoop.ozone.recon.ReconServerConfigKeys.OZONE_RECON_HTTPS_BIND_HOST_KEY;
import static org.apache.hadoop.ozone.recon.ReconServerConfigKeys.OZONE_RECON_HTTP_BIND_HOST_KEY;
import static org.apache.hadoop.ozone.recon.ReconServerConfigKeys.OZONE_RECON_HTTP_ENABLED_KEY;
import static org.apache.hadoop.ozone.recon.ReconServerConfigKeys.OZONE_RECON_OM_SNAPSHOT_DB_DIR;
import static org.apache.hadoop.ozone.recon.ReconServerConfigKeys.OZONE_RECON_SCM_DB_DIR;

import java.nio.file.Path;
import java.time.Duration;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.ozone.recon.ConfigurationProvider;
import org.apache.hadoop.ozone.recon.ReconServer;

/**
 * Concrete {@link LocalReconController} loaded only when {@code --recon} is enabled and
 * {@code ozone-recon} is present on the classpath.
 */
final class LocalReconService implements LocalReconController {

  private ReconServer reconServer;

  LocalReconService() {
  }

  @Override
  public String httpEnabledConfigKey() {
    return OZONE_RECON_HTTP_ENABLED_KEY;
  }

  @Override
  public void configureStorageAndBindHosts(OzoneConfiguration conf, Path reconDir, String bindHost) {
    conf.setIfUnset(OZONE_RECON_DB_DIR, reconDir.toString());
    conf.setIfUnset(OZONE_RECON_OM_SNAPSHOT_DB_DIR, reconDir.toString());
    conf.setIfUnset(OZONE_RECON_SCM_DB_DIR, reconDir.toString());
    conf.set(OZONE_RECON_HTTP_BIND_HOST_KEY, bindHost);
    conf.set(OZONE_RECON_HTTPS_BIND_HOST_KEY, bindHost);
  }

  @Override
  public void start(OzoneConfiguration conf, Duration timeout, Duration totalTimeout) throws Exception {
    // ReconServer reads ConfigurationProvider; setConfiguration() keeps the first value.
    ConfigurationProvider.resetConfiguration();
    ConfigurationProvider.setConfiguration(new OzoneConfiguration(conf));
    ReconServer recon = new ReconServer();
    recon.getCmd().parseArgs();
    LocalOzoneCluster.executeWithinStartupTimeout("Recon", recon::call, recon::stop, timeout, totalTimeout);
    reconServer = recon;
  }

  @Override
  public void stop() {
    ReconServer service = reconServer;
    reconServer = null;
    if (service != null) {
      service.stop();
      service.join();
    }
  }
}
