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

import org.apache.avro.Schema;
import org.apache.avro.file.CodecFactory;
import org.apache.avro.file.DataFileReader;
import org.apache.avro.file.DataFileWriter;
import org.apache.avro.file.SeekableByteArrayInput;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.junit.Assert;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.util.Collections;

/**
 * Verifies Avro xz compression codec works end-to-end on the format-avro classpath.
 */
public class AvroXzCodecTest {

  private static final Schema SCHEMA = Schema.createRecord("TestRecord", null, null, false,
    Collections.singletonList(
      new Schema.Field("payload", Schema.create(Schema.Type.STRING), null, null)));

  @Test
  public void testXzCodecRoundTrip() throws Exception {
    GenericRecord expected = new GenericData.Record(SCHEMA);
    expected.put("payload", "format-avro-xz-codec-verification-payload");

    ByteArrayOutputStream out = new ByteArrayOutputStream();
    try (DataFileWriter<GenericRecord> writer = new DataFileWriter<>(new GenericDatumWriter<>(SCHEMA))) {
      writer.setCodec(CodecFactory.fromString("xz"));
      writer.create(SCHEMA, out);
      writer.append(expected);
    }

    try (DataFileReader<GenericRecord> reader = new DataFileReader<>(
      new SeekableByteArrayInput(out.toByteArray()), new GenericDatumReader<>(SCHEMA))) {
      Assert.assertTrue(reader.hasNext());
      GenericRecord actual = reader.next();
      Assert.assertEquals("format-avro-xz-codec-verification-payload", actual.get("payload").toString());
      Assert.assertFalse(reader.hasNext());
    }
  }
}
