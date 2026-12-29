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

import java.util.concurrent.atomic.AtomicLong;
import org.eclipse.jetty.ee8.cdi.CdiDecoratingListener;
import org.eclipse.jetty.ee8.cdi.CdiServletContainerInitializer;
import org.eclipse.jetty.ee8.servlet.ServletContextHandler;

/**
 * Wires Weld into a Jetty 12 servlet context with an isolated Weld container ID.
 *
 * <p>Weld picks its Jetty integration by probing candidates in order, and
 * {@code JettyContainer} matches only when the {@code org.eclipse.jetty.cdi}
 * context attribute is set. Without it Weld falls through to
 * {@code JettyLegacyContainer}, which still detects on
 * {@code org.eclipse.jetty.util.Decorator} (a class Jetty 12 kept) and then
 * fails in {@code LegacyWeldDecorator} on the removed
 * {@code org.eclipse.jetty.servlet.ServletContextHandler} with a
 * {@code NoClassDefFoundError} -- an {@code Error}, so Weld's
 * {@code catch (Exception)} does not contain it and context startup fails.
 *
 * <p>Assigning each web context a unique {@code WELD_CONTEXT_ID_KEY} prevents
 * multiple Jetty contexts in the same JVM (such as {@code s3gateway},
 * {@code s3g-web}, and {@code s3g-sts}) from overwriting each other under
 * Weld's default {@code STATIC_INSTANCE} registry entry and throwing
 * {@code IllegalStateException} during shutdown. Setting the
 * {@code org.eclipse.jetty.cdi} init parameter to {@code CdiDecoratingListener}
 * also prevents Jetty's {@link CdiServletContainerInitializer} from installing
 * {@code CdiSpiDecorator}, which calls {@code CDI.current()} (requiring
 * {@code STATIC_INSTANCE}). {@link ServletContextBeanManagerProvider} pairs
 * with this isolation so Jersey resolves each context's own {@code BeanManager}.
 */
final class WeldCdiIntegration {

  static final String WELD_CONTEXT_ID_KEY = "WELD_CONTEXT_ID_KEY";
  static final String WELD_BEAN_MANAGER_ATTRIBUTE =
      "org.jboss.weld.environment.servlet.javax.enterprise.inject.spi.BeanManager";

  private static final AtomicLong CONTEXT_ID_SEQUENCE = new AtomicLong();

  private WeldCdiIntegration() {
  }

  /**
   * Assign a unique Weld context ID and install Jetty's CDI decorating listener
   * on the context. Must run before the context is started. Only an enabled
   * server has a context, so callers guard on {@code isEnabled()}.
   */
  static void enable(ServletContextHandler context, String contextName) {
    String prefix = (contextName == null || contextName.isEmpty()) ? "s3g" : contextName;
    context.setInitParameter(WELD_CONTEXT_ID_KEY, prefix + "-" + CONTEXT_ID_SEQUENCE.incrementAndGet());
    context.setInitParameter(CdiServletContainerInitializer.CDI_INTEGRATION_ATTRIBUTE, CdiDecoratingListener.MODE);
    new CdiDecoratingListener(context);
  }

  /**
   * Configures a non-Weld web context so Jetty's {@link CdiServletContainerInitializer}
   * does not install {@code CdiSpiDecorator} (which invokes {@code CDI.current()} on every
   * servlet/filter instantiation and fails with {@code STATIC_INSTANCE} when Weld is absent
   * or isolated by context ID).
   */
  static void disableSpiDecorator(ServletContextHandler context) {
    context.setInitParameter(CdiServletContainerInitializer.CDI_INTEGRATION_ATTRIBUTE, CdiDecoratingListener.MODE);
  }
}
