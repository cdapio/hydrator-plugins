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

import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import javax.annotation.Nullable;

/**
 * Read-only {@link Arguments} facade backed by an unmodifiable snapshot so preview scripts
 * cannot mutate runtime arguments via concrete {@code SettableArguments} methods or live
 * iterators.
 */
final class ReadOnlyArguments implements Arguments {
  private final Map<String, String> arguments;

  ReadOnlyArguments(Arguments sourceArguments) {
    Objects.requireNonNull(sourceArguments, "sourceArguments");
    Map<String, String> copy = new LinkedHashMap<>();
    for (Map.Entry<String, String> entry : sourceArguments) {
      copy.put(entry.getKey(), entry.getValue());
    }
    this.arguments = Collections.unmodifiableMap(copy);
  }

  @Override
  public boolean has(String name) {
    return arguments.containsKey(name);
  }

  @Override
  @Nullable
  public String get(String name) {
    return arguments.get(name);
  }

  @Override
  public Iterator<Map.Entry<String, String>> iterator() {
    return arguments.entrySet().iterator();
  }
}
