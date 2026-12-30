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
import java.nio.file.Path;
import java.time.Duration;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;

/**
 * Lazily loaded adapter around Recon so {@link LocalOzoneCluster} has no direct bytecode dependency
 * on {@code ozone-recon} when running headless without {@code --recon} in slim distributions.
 */
interface LocalReconController {

  String RECON_SERVER_CLASS_NAME = "org.apache.hadoop.ozone.recon.ReconServer";
  String LOCAL_RECON_SERVICE_CLASS_NAME = "org.apache.hadoop.ozone.local.LocalReconService";

  String httpEnabledConfigKey();

  void configureStorageAndBindHosts(OzoneConfiguration conf, Path reconDir, String bindHost);

  void start(OzoneConfiguration conf, Duration timeout, Duration totalTimeout) throws Exception;

  void stop();

  static LocalReconController createIfAvailable() throws IOException {
    return createIfAvailable(LocalReconController.class.getClassLoader());
  }

  static LocalReconController createIfAvailable(ClassLoader classLoader) throws IOException {
    try {
      Class.forName(RECON_SERVER_CLASS_NAME, false, classLoader);
      Class<?> serviceClass = Class.forName(LOCAL_RECON_SERVICE_CLASS_NAME, true, classLoader);
      return (LocalReconController) serviceClass.getDeclaredConstructor().newInstance();
    } catch (ClassNotFoundException | NoClassDefFoundError ex) {
      throw new IOException(
          "Recon is not included in this distribution. Use the full Apache Ozone distribution to run with --recon.",
          ex);
    } catch (ReflectiveOperationException ex) {
      throw new IOException("Failed to initialize local Recon service.", ex);
    }
  }
}
