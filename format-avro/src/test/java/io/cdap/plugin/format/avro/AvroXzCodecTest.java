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

package io.cdap.plugin.format.avro;

import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.reflect.Constructor;
import java.lang.reflect.Method;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Enumeration;
import java.util.List;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;

/**
 * Verifies Avro compression codecs (snappy, deflate, bzip2, xz) work end-to-end using only the packaged
 * format-avro bundle JAR and its embedded {@code lib/} dependencies.
 */
public class AvroXzCodecTest {

  private static final String TEST_SCHEMA_JSON =
    "{\"type\":\"record\",\"name\":\"TestRecord\","
      + "\"fields\":[{\"name\":\"payload\",\"type\":\"string\"}]}";

  @Rule
  public TemporaryFolder temporaryFolder = new TemporaryFolder();

  @Test
  public void testSnappyCodecRoundTripInBundleClassLoader() throws Exception {
    runCodecRoundTripInBundleClassLoader("snappy", "format-avro-snappy-codec-verification-payload");
  }

  @Test
  public void testDeflateCodecRoundTripInBundleClassLoader() throws Exception {
    runCodecRoundTripInBundleClassLoader("deflate", "format-avro-deflate-codec-verification-payload");
  }

  @Test
  public void testXzCodecRoundTripInBundleClassLoader() throws Exception {
    runCodecRoundTripInBundleClassLoader("xz", "format-avro-xz-codec-verification-payload");
  }

  @Test
  public void testBzip2CodecRoundTripInBundleClassLoader() throws Exception {
    runCodecRoundTripInBundleClassLoader("bzip2", "format-avro-bzip2-codec-verification-payload");
  }

  private void runCodecRoundTripInBundleClassLoader(String codecName, String payload) throws Exception {
    File bundleJar = resolveBundleJar();
    List<URL> urls = extractBundleLibJars(bundleJar);

    // Delegate only to the JDK platform/ext classloader (plus org.slf4j.* provided by CDAP at runtime),
    // excluding Maven's test classpath and provided Hadoop/Spark dependencies.
    ClassLoader parent = new Slf4jDelegatingClassLoader(ClassLoader.getSystemClassLoader().getParent());
    try (URLClassLoader isolated = new URLClassLoader(urls.toArray(new URL[0]), parent)) {
      Class<?> schemaClass = isolated.loadClass("org.apache.avro.Schema");
      Class<?> parserClass = isolated.loadClass("org.apache.avro.Schema$Parser");
      Class<?> codecFactoryClass = isolated.loadClass("org.apache.avro.file.CodecFactory");
      Class<?> datumWriterClass = isolated.loadClass("org.apache.avro.io.DatumWriter");
      Class<?> genericDatumWriterClass = isolated.loadClass("org.apache.avro.generic.GenericDatumWriter");
      Class<?> dataFileWriterClass = isolated.loadClass("org.apache.avro.file.DataFileWriter");
      Class<?> genericRecordClass = isolated.loadClass("org.apache.avro.generic.GenericData$Record");
      Class<?> seekableInputClass = isolated.loadClass("org.apache.avro.file.SeekableInput");
      Class<?> seekableByteArrayInputClass = isolated.loadClass("org.apache.avro.file.SeekableByteArrayInput");
      Class<?> datumReaderClass = isolated.loadClass("org.apache.avro.io.DatumReader");
      Class<?> genericDatumReaderClass = isolated.loadClass("org.apache.avro.generic.GenericDatumReader");
      Class<?> dataFileReaderClass = isolated.loadClass("org.apache.avro.file.DataFileReader");

      Assert.assertSame(isolated, codecFactoryClass.getClassLoader());
      Assert.assertSame(isolated,
                        isolated.loadClass("org.apache.commons.io.build.AbstractStreamBuilder").getClassLoader());

      Object parser = parserClass.getConstructor().newInstance();
      Object schema = parserClass.getMethod("parse", String.class).invoke(parser, TEST_SCHEMA_JSON);

      Object expected = genericRecordClass.getConstructor(schemaClass).newInstance(schema);
      genericRecordClass.getMethod("put", String.class, Object.class).invoke(expected, "payload", payload);

      ByteArrayOutputStream out = new ByteArrayOutputStream();
      Object datumWriter = genericDatumWriterClass.getConstructor(schemaClass).newInstance(schema);
      Object writer = dataFileWriterClass.getConstructor(datumWriterClass).newInstance(datumWriter);
      try {
        Object codec = codecFactoryClass.getMethod("fromString", String.class).invoke(null, codecName);
        dataFileWriterClass.getMethod("setCodec", codecFactoryClass).invoke(writer, codec);
        dataFileWriterClass.getMethod("create", schemaClass, OutputStream.class).invoke(writer, schema, out);
        dataFileWriterClass.getMethod("append", Object.class).invoke(writer, expected);
      } finally {
        dataFileWriterClass.getMethod("close").invoke(writer);
      }

      Object seekableInput = seekableByteArrayInputClass
        .getConstructor(byte[].class).newInstance((Object) out.toByteArray());
      Object datumReader = genericDatumReaderClass.getConstructor(schemaClass).newInstance(schema);
      Constructor<?> readerCtor = dataFileReaderClass.getConstructor(seekableInputClass, datumReaderClass);
      Object reader = readerCtor.newInstance(seekableInput, datumReader);
      try {
        Method getMetaString = dataFileReaderClass.getMethod("getMetaString", String.class);
        Assert.assertEquals(codecName, getMetaString.invoke(reader, "avro.codec"));

        Method hasNext = dataFileReaderClass.getMethod("hasNext");
        Method next = dataFileReaderClass.getMethod("next");
        Assert.assertEquals(Boolean.TRUE, hasNext.invoke(reader));
        Object actual = next.invoke(reader);
        Object actualPayload = actual.getClass().getMethod("get", String.class).invoke(actual, "payload");
        Assert.assertEquals(payload, actualPayload.toString());
        Assert.assertEquals(Boolean.FALSE, hasNext.invoke(reader));
      } finally {
        dataFileReaderClass.getMethod("close").invoke(reader);
      }
    }
  }

  private File resolveBundleJar() {
    String configuredPath = System.getProperty("format.avro.bundle.jar");
    if (configuredPath != null && !configuredPath.isEmpty()) {
      File jar = new File(configuredPath);
      Assert.assertTrue("Bundle JAR not found at " + jar.getAbsolutePath(), jar.isFile());
      return jar;
    }
    File targetDir = new File("target");
    File[] matches = targetDir.listFiles(
      (dir, name) -> name.startsWith("format-avro-") && name.endsWith(".jar")
        && !name.endsWith("-sources.jar") && !name.endsWith("-javadoc.jar") && !name.endsWith("-tests.jar"));
    Assert.assertTrue("No format-avro bundle JAR found in " + targetDir.getAbsolutePath(),
                      matches != null && matches.length > 0);
    return matches[0];
  }

  private List<URL> extractBundleLibJars(File bundleJar) throws IOException {
    Path extractDir = temporaryFolder.newFolder("bundle-lib").toPath();
    List<URL> urls = new ArrayList<>();
    urls.add(bundleJar.toURI().toURL());

    boolean hasCommonsIo = false;
    boolean hasCommonsCompress = false;
    boolean hasXz = false;

    try (JarFile jarFile = new JarFile(bundleJar)) {
      Enumeration<JarEntry> entries = jarFile.entries();
      while (entries.hasMoreElements()) {
        JarEntry entry = entries.nextElement();
        String name = entry.getName();
        if (entry.isDirectory() || !name.startsWith("lib/") || !name.endsWith(".jar")) {
          continue;
        }
        String fileName = name.substring("lib/".length());
        Assert.assertFalse("Unexpected Jetty JAR in bundle lib/: " + fileName,
                           fileName.contains("jetty"));
        if (fileName.startsWith("commons-io-")) {
          hasCommonsIo = true;
        } else if (fileName.startsWith("commons-compress-")) {
          hasCommonsCompress = true;
        } else if (fileName.startsWith("xz-")) {
          hasXz = true;
        }

        Path dest = extractDir.resolve(fileName);
        try (InputStream in = jarFile.getInputStream(entry)) {
          Files.copy(in, dest, StandardCopyOption.REPLACE_EXISTING);
        }
        urls.add(dest.toUri().toURL());
      }
    }

    Assert.assertTrue("Expected commons-io JAR in bundle lib/", hasCommonsIo);
    Assert.assertTrue("Expected commons-compress JAR in bundle lib/", hasCommonsCompress);
    Assert.assertTrue("Expected xz JAR in bundle lib/", hasXz);
    return urls;
  }

  /**
   * Minimal parent classloader mirroring CDAP's runtime delegation of {@code org.slf4j.*}
   * while hiding the rest of the Maven test classpath.
   */
  private static final class Slf4jDelegatingClassLoader extends ClassLoader {
    Slf4jDelegatingClassLoader(ClassLoader parent) {
      super(parent);
    }

    @Override
    protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
      if (name.startsWith("org.slf4j.")) {
        return AvroXzCodecTest.class.getClassLoader().loadClass(name);
      }
      return super.loadClass(name, resolve);
    }
  }
}
