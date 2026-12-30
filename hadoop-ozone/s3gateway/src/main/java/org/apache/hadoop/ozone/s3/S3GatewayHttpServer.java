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

package org.apache.hadoop.ozone.s3;

import jakarta.annotation.Nullable;
import java.io.IOException;
import java.util.EnumSet;
import javax.servlet.DispatcherType;
import org.apache.hadoop.hdds.conf.MutableConfigurationSource;
import org.apache.hadoop.hdds.server.http.BaseHttpServer;
import org.apache.hadoop.ozone.s3.signature.LocalS3AuthVerifier;
import org.eclipse.jetty.ee8.servlet.FilterHolder;

/**
 * Http server to provide S3-compatible API.
 */
public class S3GatewayHttpServer extends BaseHttpServer {

  /**
   * Default offset between two filters.
   */
  public static final int FILTER_PRIORITY_DO_AFTER = 50;

  /**
   * ServletContext attribute holding an in-memory {@link LocalS3AuthVerifier} when
   * started embedded by {@code ozone local}. Never populated by standalone {@code ozone s3g}.
   */
  static final String LOCAL_S3_AUTH_VERIFIER_ATTRIBUTE =
      "org.apache.hadoop.ozone.s3.localAuthVerifier";

  /**
   * Explicit fail-closed marker paired with {@link #LOCAL_S3_AUTH_VERIFIER_ATTRIBUTE} so
   * {@link AuthorizationFilter} rejects requests if local auth was requested but the
   * verifier attribute is missing or misconfigured.
   */
  static final String LOCAL_S3_AUTH_REQUIRED_ATTRIBUTE =
      "org.apache.hadoop.ozone.s3.localAuthRequired";

  public S3GatewayHttpServer(MutableConfigurationSource conf, String name)
      throws IOException {
    this(conf, name, null, null, null);
  }

  S3GatewayHttpServer(MutableConfigurationSource conf, String name,
      @Nullable LocalS3AuthVerifier localAuthVerifier) throws IOException {
    this(conf, name, localAuthVerifier, null, null);
  }

  S3GatewayHttpServer(MutableConfigurationSource conf, String name,
      @Nullable LocalS3AuthVerifier localAuthVerifier,
      @Nullable LocalS3HealthFilter localHealthFilter) throws IOException {
    this(conf, name, localAuthVerifier, localHealthFilter, null);
  }

  S3GatewayHttpServer(MutableConfigurationSource conf, String name,
      @Nullable LocalS3AuthVerifier localAuthVerifier,
      @Nullable LocalS3HealthFilter localHealthFilter,
      @Nullable LocalS3CorsFilter localCorsFilter) throws IOException {
    super(conf, name);
    if (isEnabled()) {
      WeldCdiIntegration.enable(getWebAppContext(), name);
      if (localHealthFilter != null) {
        getWebAppContext().addFilter(new FilterHolder(localHealthFilter), "/*",
            EnumSet.of(DispatcherType.REQUEST));
      }
      if (localCorsFilter != null) {
        getWebAppContext().addFilter(new FilterHolder(localCorsFilter), "/*",
            EnumSet.of(DispatcherType.REQUEST));
      }
      if (localAuthVerifier != null) {
        getWebAppContext().setAttribute(LOCAL_S3_AUTH_REQUIRED_ATTRIBUTE, Boolean.TRUE);
        getWebAppContext().setAttribute(LOCAL_S3_AUTH_VERIFIER_ATTRIBUTE, localAuthVerifier);
      }
    }
  }

  @Override
  protected boolean shouldAddDefaultApps() {
    return false;
  }

  @Override
  protected boolean shouldAllowAmbiguousUri() {
    return true;
  }

  @Override
  protected boolean shouldAllowEncodedDotSegments() {
    return true;
  }

  @Override
  protected boolean shouldUseCaseSensitiveHeaderCache() {
    return true;
  }

  @Override
  protected String getHttpAddressKey() {
    return S3GatewayConfigKeys.OZONE_S3G_HTTP_ADDRESS_KEY;
  }

  @Override
  protected String getHttpBindHostKey() {
    return S3GatewayConfigKeys.OZONE_S3G_HTTP_BIND_HOST_KEY;
  }

  @Override
  protected String getHttpsAddressKey() {
    return S3GatewayConfigKeys.OZONE_S3G_HTTPS_ADDRESS_KEY;
  }

  @Override
  protected String getHttpsBindHostKey() {
    return S3GatewayConfigKeys.OZONE_S3G_HTTPS_BIND_HOST_KEY;
  }

  @Override
  protected String getBindHostDefault() {
    return S3GatewayConfigKeys.OZONE_S3G_HTTP_BIND_HOST_DEFAULT;
  }

  @Override
  protected int getHttpBindPortDefault() {
    return S3GatewayConfigKeys.OZONE_S3G_HTTP_BIND_PORT_DEFAULT;
  }

  @Override
  protected int getHttpsBindPortDefault() {
    return S3GatewayConfigKeys.OZONE_S3G_HTTPS_BIND_PORT_DEFAULT;
  }

  @Override
  protected String getKeytabFile() {
    return S3GatewayConfigKeys.OZONE_S3G_KEYTAB_FILE;
  }

  @Override
  protected String getSpnegoPrincipal() {
    return S3GatewayConfigKeys.OZONE_S3G_WEB_AUTHENTICATION_KERBEROS_PRINCIPAL;
  }

  @Override
  protected String getEnabledKey() {
    return S3GatewayConfigKeys.OZONE_S3G_HTTP_ENABLED_KEY;
  }

  @Override
  protected String getHttpAuthType() {
    return S3GatewayConfigKeys.OZONE_S3G_HTTP_AUTH_TYPE;
  }

  @Override
  protected String getHttpAuthConfigPrefix() {
    return S3GatewayConfigKeys.OZONE_S3G_HTTP_AUTH_CONFIG_PREFIX;
  }

}
