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

import jdk.nashorn.api.scripting.ClassFilter;
import jdk.nashorn.api.scripting.NashornScriptEngineFactory;

import javax.script.ScriptEngine;

/**
 * Isolated Nashorn factory holding all {@code jdk.nashorn.api.scripting.*} references so
 * {@link JavaScriptPreviewSandbox} loads and verifies cleanly on JVMs without Nashorn
 * (allowing fail-closed handling when preview engine initialization runs).
 */
final class NashornPreviewEngineFactory implements ClassFilter {
  private static final NashornPreviewEngineFactory INSTANCE = new NashornPreviewEngineFactory();

  private NashornPreviewEngineFactory() {
  }

  static ScriptEngine createEngine(ClassLoader loader) {
    return new NashornScriptEngineFactory().getScriptEngine(new String[0], loader, INSTANCE);
  }

  @Override
  public boolean exposeToScripts(String className) {
    return JavaScriptPreviewClassAllowlist.isAllowed(className);
  }
}
