/*
 * Copyright © 2026 Cask Data, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not
 * use this file except in compliance with the License. You may obtain a copy of
 * the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations under
 * the License.
 */

package io.cdap.plugin.transform;

import com.google.common.base.Throwables;
import io.cdap.cdap.etl.api.Arguments;
import io.cdap.cdap.etl.api.TransformContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.List;
import javax.annotation.Nullable;
import javax.script.Bindings;
import javax.script.ScriptContext;
import javax.script.ScriptEngine;

/**
 * Preview-only security sandbox for {@link JavaScriptTransform}.
 *
 * <p>Enforces {@link JavaScriptPreviewClassAllowlist} via Nashorn {@code ClassFilter},
 * removes built-in Nashorn escape globals ({@code __noSuchProperty__}, {@code load},
 * {@code loadWithNewGlobal}, {@code quit}, {@code exit}) from {@link ScriptContext#ENGINE_SCOPE},
 * wraps injected host objects ({@link Logger}, {@link Arguments}) to prevent concrete-type escape,
 * and formats blocked-class errors for preview users.
 */
final class JavaScriptPreviewSandbox {
  private static final Logger LOG = LoggerFactory.getLogger(JavaScriptPreviewSandbox.class);

  private static final List<String> BLOCKED_GLOBALS = Arrays.asList(
      "__noSuchProperty__", "load", "loadWithNewGlobal", "quit", "exit");

  private static final String BLOCKED_CLASS_ERROR_FORMAT =
      "Java class '%s' is not allowed during pipeline preview. Only safe standard library classes are "
          + "permitted in preview; running these are supported in pipeline run although not recommended.";

  private JavaScriptPreviewSandbox() {
  }

  /**
   * Determines whether the current script execution should use the preview sandbox.
   *
   * <p>Returns {@code true} defensively if {@code context} is {@code null}. Otherwise delegates
   * to {@link TransformContext#isPreviewEnabled()} (inherited from {@code StageContext}),
   * falling back to {@code false} with a warning only if the method is absent on an older CDAP
   * runtime. Unexpected runtime exceptions are propagated rather than failing open.
   */
  static boolean isPreviewRun(@Nullable TransformContext context) {
    if (context == null) {
      return true;
    }
    try {
      return context.isPreviewEnabled();
    } catch (NoSuchMethodError e) {
      LOG.warn("StageContext#isPreviewEnabled() is unavailable on this CDAP runtime; "
          + "JavaScriptTransform preview sandbox disabled.", e);
      return false;
    }
  }

  static ScriptEngine createEngine(@Nullable ClassLoader classLoader) {
    ClassLoader effectiveLoader = classLoader != null ? classLoader : JavaScriptPreviewSandbox.class.getClassLoader();
    ScriptEngine engine = NashornPreviewEngineFactory.createEngine(effectiveLoader);
    removeEscapeGlobals(engine);
    return engine;
  }

  static Logger wrapLogger(Logger delegate) {
    return new SafePreviewLogger(delegate);
  }

  static Arguments wrapArguments(Arguments delegate) {
    return new ReadOnlyArguments(delegate);
  }

  private static void removeEscapeGlobals(ScriptEngine engine) {
    Bindings bindings = engine.getBindings(ScriptContext.ENGINE_SCOPE);
    if (bindings == null) {
      throw new IllegalStateException("ENGINE_SCOPE bindings are unavailable.");
    }
    for (String global : BLOCKED_GLOBALS) {
      bindings.remove(global);
    }
  }

  @Nullable
  static String blockedClassError(@Nullable Throwable throwable) {
    if (throwable == null) {
      return null;
    }
    for (Throwable cur : Throwables.getCausalChain(throwable)) {
      if (cur instanceof ClassNotFoundException) {
        String className = cur.getMessage() != null ? cur.getMessage().trim() : "";
        return String.format(BLOCKED_CLASS_ERROR_FORMAT, className.isEmpty() ? "unknown" : className);
      }
    }
    return null;
  }
}
