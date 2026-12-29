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

import javax.enterprise.inject.spi.BeanManager;
import javax.enterprise.inject.spi.CDI;
import javax.naming.InitialContext;
import javax.naming.NamingException;
import javax.servlet.ServletContext;
import org.eclipse.jetty.ee8.nested.ContextHandler;
import org.glassfish.jersey.ext.cdi1x.internal.spi.BeanManagerProvider;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Resolves the Weld {@link BeanManager} bound to the active Jetty {@link ServletContext}.
 *
 * <p>When each S3 Gateway web context runs with a distinct {@code WELD_CONTEXT_ID_KEY},
 * Jersey's {@code DefaultBeanManagerProvider} falls back to {@code CDI.current()}, which
 * only resolves {@code STATIC_INSTANCE}. Looking up the context attribute first ensures
 * each Jersey application binds to its own Weld container while preserving the standard
 * JNDI / {@code CDI.current()} fallback outside Jetty.
 */
public class ServletContextBeanManagerProvider implements BeanManagerProvider {

  private static final Logger LOG = LoggerFactory.getLogger(ServletContextBeanManagerProvider.class);

  @Override
  public BeanManager getBeanManager() {
    ServletContext currentContext = ContextHandler.getCurrentContext();
    if (currentContext != null) {
      Object manager = currentContext.getAttribute(WeldCdiIntegration.WELD_BEAN_MANAGER_ATTRIBUTE);
      if (manager instanceof BeanManager) {
        return (BeanManager) manager;
      }
    }
    return fallbackLookup();
  }

  private static BeanManager fallbackLookup() {
    InitialContext initialContext = null;
    try {
      initialContext = new InitialContext();
      return (BeanManager) initialContext.lookup("java:comp/BeanManager");
    } catch (Exception jndiException) {
      try {
        return CDI.current().getBeanManager();
      } catch (Exception cdiException) {
        LOG.debug("Unable to locate CDI BeanManager via ServletContext, JNDI, or CDI.current()", cdiException);
        return null;
      }
    } finally {
      if (initialContext != null) {
        try {
          initialContext.close();
        } catch (NamingException ignored) {
          // Ignore close errors during lookup cleanup.
        }
      }
    }
  }
}
