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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableSet;

import javax.annotation.Nullable;

/**
 * Unconfigurable, exact-match allowlist of 32 Java standard library classes (Wrangler's
 * {@code DefaultJexlAllowlist} JDK classes plus core {@code java.math}/{@code java.time}
 * ES5-gap companions) permitted during pipeline preview in {@link JavaScriptTransform}.
 *
 * <p>Excludes I/O, networking, process execution, reflection, scripting, JCA providers,
 * and global state mutators.
 */
final class JavaScriptPreviewClassAllowlist {

  @VisibleForTesting
  static final ImmutableSet<String> ALLOWED_CLASSES = ImmutableSet.<String>builder()
      // Data types
      .add("java.lang.Boolean", "java.lang.Byte", "java.lang.Character", "java.lang.Double",
          "java.lang.Float", "java.lang.Integer", "java.lang.Long", "java.lang.Short")
      // Strings
      .add("java.lang.String", "java.lang.StringBuilder", "java.util.StringJoiner")
      // Math
      .add("java.lang.Math", "java.math.BigDecimal", "java.math.BigInteger",
          "java.math.MathContext", "java.math.RoundingMode")
      // Time
      .add("java.time.ZonedDateTime", "java.time.LocalDate", "java.time.LocalTime",
          "java.time.LocalDateTime", "java.time.OffsetDateTime", "java.time.Instant",
          "java.time.ZoneId", "java.time.ZoneOffset", "java.time.Duration", "java.time.Period",
          "java.time.format.DateTimeFormatter", "java.time.temporal.ChronoUnit")
      // Utilities
      .add("java.util.Arrays", "java.util.Collections", "java.util.UUID", "java.util.Base64")
      .build();

  private JavaScriptPreviewClassAllowlist() {
  }

  static boolean isAllowed(@Nullable String className) {
    return className != null && ALLOWED_CLASSES.contains(className);
  }
}
