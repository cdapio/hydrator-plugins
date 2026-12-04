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

import io.cdap.cdap.etl.api.Arguments;
import io.cdap.cdap.etl.mock.common.MockArguments;
import io.cdap.cdap.etl.mock.transform.MockTransformContext;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.Marker;
import org.slf4j.MarkerFactory;

import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import javax.script.Bindings;
import javax.script.ScriptContext;
import javax.script.ScriptEngine;
import javax.script.ScriptException;

/**
 * Unit tests for {@link JavaScriptPreviewSandbox}.
 */
public class JavaScriptPreviewSandboxTest {

  @Test
  public void testAllowlistIsImmutableAll32ClassesExistAndExcludesDangerousClasses() throws Exception {
    Set<String> allowlist = JavaScriptPreviewClassAllowlist.ALLOWED_CLASSES;
    Assert.assertEquals(32, allowlist.size());
    Assert.assertThrows(UnsupportedOperationException.class, () -> allowlist.add("java.net.URL"));
    Assert.assertThrows(UnsupportedOperationException.class, () -> allowlist.remove("java.math.BigDecimal"));

    ClassLoader classLoader = getClass().getClassLoader();
    for (String className : allowlist) {
      Assert.assertNotNull(className, Class.forName(className, false, classLoader));
      Assert.assertTrue("Expected class to be allowed: " + className,
          JavaScriptPreviewClassAllowlist.isAllowed(className));
    }

    List<String> disallowed = Arrays.asList(
        null, "", "java.math.*", "java.math.BigDecimal$Fake",
        "java.net.URL", "java.net.HttpURLConnection", "java.net.Socket",
        "java.lang.Runtime", "java.lang.ProcessBuilder", "java.lang.System",
        "java.lang.Class", "java.lang.ClassLoader", "java.lang.Thread",
        "java.io.File", "java.io.FileInputStream", "java.nio.file.Files",
        "javax.script.ScriptEngineManager",
        "java.security.MessageDigest", "javax.crypto.Mac", "java.security.SecureRandom", "java.security.Security",
        "java.util.TimeZone", "java.util.Locale", "java.time.Clock", "java.time.zone.ZoneRulesProvider",
        "java.net.URLEncoder", "java.text.Normalizer", "java.util.HashMap", "java.util.regex.Pattern");
    for (String className : disallowed) {
      Assert.assertFalse("Expected class to be disallowed: " + className,
          JavaScriptPreviewClassAllowlist.isAllowed(className));
    }
  }

  @Test
  public void testIsPreviewRunDelegatesToContextAndFailsClosedOnErrors() {
    // Null context fails closed to sandboxed mode.
    Assert.assertTrue(JavaScriptPreviewSandbox.isPreviewRun(null));

    // Contexts implementing StageContext#isPreviewEnabled() return its exact boolean value.
    Assert.assertTrue(JavaScriptPreviewSandbox.isPreviewRun(new PublicPreviewContext(true)));
    Assert.assertTrue(JavaScriptPreviewSandbox.isPreviewRun(new PrivatePreviewContext(true)));
    Assert.assertFalse(JavaScriptPreviewSandbox.isPreviewRun(new PublicPreviewContext(false)));
    Assert.assertFalse(JavaScriptPreviewSandbox.isPreviewRun(new PrivatePreviewContext(false)));
    Assert.assertFalse(JavaScriptPreviewSandbox.isPreviewRun(new MockTransformContext()));

    // Older CDAP runtimes lacking isPreviewEnabled() fall back to false with a warning.
    Assert.assertFalse(JavaScriptPreviewSandbox.isPreviewRun(new LegacyRuntimePreviewContext()));

    // Unexpected runtime failures must propagate instead of silently failing open.
    Assert.assertThrows(IllegalStateException.class,
                        () -> JavaScriptPreviewSandbox.isPreviewRun(new ThrowingPreviewContext()));
  }

  @Test
  public void testWrapLoggerExposesOnlySlf4jMethodsAndDelegates() throws Exception {
    Logger raw = LoggerFactory.getLogger(JavaScriptPreviewSandboxTest.class);
    // Verify the test classpath binds Logback so the wrapper test is non-vacuous.
    Assert.assertNotNull(raw.getClass().getMethod("getLoggerContext"));

    Logger safe = JavaScriptPreviewSandbox.wrapLogger(raw);
    Assert.assertEquals(raw.getName(), safe.getName());
    Assert.assertThrows(NoSuchMethodException.class, () -> safe.getClass().getMethod("getLoggerContext"));
    Assert.assertThrows(NoSuchMethodException.class, () -> safe.getClass().getMethod("detachAndStopAllAppenders"));

    for (Method method : safe.getClass().getMethods()) {
      if (method.getDeclaringClass() == Object.class) {
        continue;
      }
      Assert.assertNotNull("Unexpected public method exposed on SafePreviewLogger: " + method,
                           Logger.class.getMethod(method.getName(), method.getParameterTypes()));
    }

    Logger delegate = Mockito.mock(Logger.class);
    Mockito.when(delegate.getName()).thenReturn("mock-logger");
    Mockito.when(delegate.isInfoEnabled()).thenReturn(true);
    Logger wrapped = JavaScriptPreviewSandbox.wrapLogger(delegate);
    Assert.assertEquals("mock-logger", wrapped.getName());
    Assert.assertTrue(wrapped.isInfoEnabled());
    wrapped.trace("t {}", 1);
    wrapped.debug("d {} {}", 1, 2);
    wrapped.info("i");
    wrapped.warn("w {} {} {}", 1, 2, 3);
    RuntimeException err = new RuntimeException("boom");
    wrapped.error("e", err);
    Marker marker = MarkerFactory.getMarker("TEST");
    wrapped.info(marker, "marked {}", "msg");
    Mockito.verify(delegate).trace("t {}", 1);
    Mockito.verify(delegate).debug("d {} {}", 1, 2);
    Mockito.verify(delegate).info("i");
    Mockito.verify(delegate).warn("w {} {} {}", 1, 2, 3);
    Mockito.verify(delegate).error("e", err);
    Mockito.verify(delegate).info(marker, "marked {}", "msg");
  }

  @Test
  public void testWrapArgumentsIsReadOnlyAndHandlesNullValues() throws Exception {
    Map<String, String> initial = new HashMap<>();
    initial.put("k", "v");
    initial.put("nullKey", null);
    MockArguments raw = new MockArguments(initial);
    // Verify the underlying implementation exposes SettableArguments methods before wrapping.
    Assert.assertNotNull(raw.getClass().getMethod("set", String.class, String.class));
    Assert.assertNotNull(raw.getClass().getMethod("asMap"));

    Arguments readOnly = JavaScriptPreviewSandbox.wrapArguments(raw);
    Assert.assertTrue(readOnly.has("k"));
    Assert.assertEquals("v", readOnly.get("k"));
    Assert.assertTrue(readOnly.has("nullKey"));
    Assert.assertNull(readOnly.get("nullKey"));
    Assert.assertFalse(readOnly.has("missing"));
    Assert.assertNull(readOnly.get("missing"));

    Assert.assertThrows(NoSuchMethodException.class,
                        () -> readOnly.getClass().getMethod("set", String.class, String.class));
    Assert.assertThrows(NoSuchMethodException.class, () -> readOnly.getClass().getMethod("asMap"));

    Iterator<Map.Entry<String, String>> it = readOnly.iterator();
    Map.Entry<String, String> entry = it.next();
    Assert.assertThrows(UnsupportedOperationException.class, it::remove);
    Assert.assertThrows(UnsupportedOperationException.class, () -> entry.setValue("mutated"));
    Assert.assertEquals("v", raw.get("k"));
  }

  @Test
  public void testblockedClassError() {
    String cnfe = JavaScriptPreviewSandbox.blockedClassError(
        new RuntimeException(new ClassNotFoundException("java.net.URL")));
    Assert.assertTrue(cnfe.contains("java.net.URL")
        && cnfe.toLowerCase(Locale.ROOT).contains("not allowed during pipeline preview"));

    String direct = JavaScriptPreviewSandbox.blockedClassError(new ClassNotFoundException("java.lang.ProcessBuilder"));
    Assert.assertTrue(direct.contains("java.lang.ProcessBuilder"));

    String wrappedInScriptErr = JavaScriptPreviewSandbox.blockedClassError(
        new ScriptException(new RuntimeException(new ClassNotFoundException("java.io.File"))));
    Assert.assertTrue(wrappedInScriptErr.contains("java.io.File"));

    Assert.assertTrue(JavaScriptPreviewSandbox.blockedClassError(new ClassNotFoundException()).contains("'unknown'"));

    Assert.assertNull(JavaScriptPreviewSandbox.blockedClassError(null));
    Assert.assertNull(JavaScriptPreviewSandbox.blockedClassError(
        new ScriptException("TypeError: Cannot call method \"foo\" of null")));
  }

  @Test
  public void testCreateEngineWithNullClassLoader() {
    ScriptEngine engine = JavaScriptPreviewSandbox.createEngine(null);
    RuntimeException blocked = Assert.assertThrows(
        RuntimeException.class, () -> engine.eval("Java.type('java.net.URL')"));
    Assert.assertTrue(blocked.getCause() instanceof ClassNotFoundException);
    Assert.assertTrue(JavaScriptPreviewSandbox.blockedClassError(blocked).contains("java.net.URL"));
  }

  @Test
  public void testCreateEngineRemovesEscapeGlobalsAndPreservesPrintAndLegacySyntax() throws Exception {
    ScriptEngine engine = JavaScriptPreviewSandbox.createEngine(getClass().getClassLoader());
    Bindings bindings = engine.getBindings(ScriptContext.ENGINE_SCOPE);

    Assert.assertEquals("function", engine.eval("typeof print"));
    Assert.assertEquals(42, ((Number) engine.eval("(function(x) x * 2)(21)")).intValue());

    List<String> removed = Arrays.asList("__noSuchProperty__", "load", "loadWithNewGlobal", "quit", "exit");
    for (String prop : removed) {
      Assert.assertFalse("Expected ENGINE_SCOPE global removed: " + prop, bindings.containsKey(prop));
      Assert.assertEquals("Expected global undefined: " + prop, "undefined", engine.eval("typeof " + prop));
    }
    Assert.assertEquals("undefined", engine.eval("typeof engine"));
    Assert.assertEquals("undefined", engine.eval("typeof context"));

    // Defining user variables with those names works safely without restoring Nashorn builtins.
    Assert.assertEquals("custom:2:undefined", engine.eval(
        "'use strict'; var load = 'custom'; var exit = 2; load + ':' + exit + ':' + typeof engine"));
  }

  /** Public subclass to test reflective {@code isPreviewEnabled()} on public context classes. */
  public static final class PublicPreviewContext extends MockTransformContext {
    private final boolean preview;

    public PublicPreviewContext(boolean preview) {
      this.preview = preview;
    }

    public boolean isPreviewEnabled() {
      return preview;
    }
  }

  private static final class PrivatePreviewContext extends MockTransformContext {
    private final boolean preview;

    PrivatePreviewContext(boolean preview) {
      this.preview = preview;
    }

    public boolean isPreviewEnabled() {
      return preview;
    }
  }

  private static final class LegacyRuntimePreviewContext extends MockTransformContext {
    @Override
    public boolean isPreviewEnabled() {
      throw new NoSuchMethodError("io.cdap.cdap.etl.api.StageContext.isPreviewEnabled()Z");
    }
  }

  private static final class ThrowingPreviewContext extends MockTransformContext {
    @Override
    public boolean isPreviewEnabled() {
      throw new IllegalStateException("simulated failure");
    }
  }
}
