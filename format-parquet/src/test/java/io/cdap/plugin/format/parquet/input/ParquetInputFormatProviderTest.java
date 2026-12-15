/*
 * Copyright © 2022 Cask Data, Inc.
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

package io.cdap.plugin.format.parquet.input;

import io.cdap.cdap.api.data.format.StructuredRecord;
import io.cdap.cdap.api.data.schema.Schema;
import io.cdap.cdap.etl.api.validation.CauseAttributes;
import io.cdap.cdap.etl.api.validation.FormatContext;
import io.cdap.cdap.etl.api.validation.ValidationFailure;
import io.cdap.cdap.etl.mock.validation.MockFailureCollector;
import io.cdap.plugin.format.SchemaDetector;
import io.cdap.plugin.format.avro.AvroToStructuredTransformer;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.GenericRecordBuilder;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.mapreduce.RecordReader;
import org.apache.hadoop.mapreduce.TaskAttemptContext;
import org.apache.hadoop.mapreduce.TaskAttemptID;
import org.apache.hadoop.mapreduce.lib.input.FileSplit;
import org.apache.hadoop.mapreduce.task.TaskAttemptContextImpl;
import org.apache.parquet.avro.AvroParquetWriter;
import org.apache.parquet.avro.AvroSchemaConverter;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.hadoop.util.HadoopOutputFile;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Types;
import org.junit.Assert;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Tests for {@link ParquetInputFormatProvider}.
 */
public class ParquetInputFormatProviderTest {
  @ClassRule
  public static final TemporaryFolder TMP_FOLDER = new TemporaryFolder();

  @Test
  public void testSchemaDetection() throws IOException {
    Configuration hConf = new Configuration();
    File parquetFile = new File(TMP_FOLDER.newFolder(), "test.parquet");
    Path parquetPath = new Path(parquetFile.toURI());
    Schema expectedSchema = Schema.recordOf("x",
                                            Schema.Field.of("id", Schema.of(Schema.Type.INT)),
                                            Schema.Field.of("name", Schema.of(Schema.Type.STRING)),
                                            Schema.Field.of("score", Schema.of(Schema.Type.DOUBLE)));
    org.apache.avro.Schema avroSchema = new org.apache.avro.Schema.Parser().parse(expectedSchema.toString());
    GenericRecord record = new GenericRecordBuilder(avroSchema)
      .set("id", 0)
      .set("name", "alice")
      .set("score", 1.0d)
      .build();

    ParquetWriter<GenericRecord> parquetWriter =
      AvroParquetWriter.<GenericRecord>builder(HadoopOutputFile.fromPath(parquetPath, hConf))
        .withSchema(avroSchema)
        .build();
    parquetWriter.write(record);
    parquetWriter.close();

    ParquetInputFormatProvider.Conf conf = new ParquetInputFormatProvider.Conf();
    ParquetInputFormatProvider formatProvider = new ParquetInputFormatProvider(conf);
    FormatContext formatContext = new FormatContext(new MockFailureCollector(), null);
    SchemaDetector schemaDetector = new SchemaDetector(formatProvider);
    Schema schema = schemaDetector.detectSchema(parquetFile.getAbsolutePath(), formatContext, Collections.emptyMap());
    Assert.assertEquals(expectedSchema, schema);
    Assert.assertTrue(formatContext.getFailureCollector().getValidationFailures().isEmpty());
  }

  @Test
  public void testPathFieldAddition() throws IOException {
    Configuration hConf = new Configuration();
    File parquetFile = new File(TMP_FOLDER.newFolder(), "pathFieldTest.parquet");
    Path parquetPath = new Path(parquetFile.toURI());
    Schema expectedSchema = Schema.recordOf("x",
                                            Schema.Field.of("id", Schema.of(Schema.Type.INT)),
                                            Schema.Field.of("name", Schema.of(Schema.Type.STRING)),
                                            Schema.Field.of("score", Schema.of(Schema.Type.DOUBLE)),
                                            Schema.Field.of("pathField", Schema.of(Schema.Type.STRING)));
    Schema inputSchema = Schema.recordOf("x",
                                         Schema.Field.of("id", Schema.of(Schema.Type.INT)),
                                         Schema.Field.of("name", Schema.of(Schema.Type.STRING)),
                                         Schema.Field.of("score", Schema.of(Schema.Type.DOUBLE)));
    org.apache.avro.Schema avroSchema = new org.apache.avro.Schema.Parser().parse(inputSchema.toString());
    GenericRecord record = new GenericRecordBuilder(avroSchema)
      .set("id", 0)
      .set("name", "alice")
      .set("score", 1.0d)
      .build();

    ParquetWriter<GenericRecord> parquetWriter =
      AvroParquetWriter.<GenericRecord>builder(HadoopOutputFile.fromPath(parquetPath, hConf))
        .withSchema(avroSchema)
        .build();
    parquetWriter.write(record);
    parquetWriter.close();

    ParquetInputFormatProvider.Conf conf = new ParquetInputFormatProvider.Conf("pathField");
    ParquetInputFormatProvider formatProvider = new ParquetInputFormatProvider(conf);
    FormatContext formatContext = new FormatContext(new MockFailureCollector(), null);
    SchemaDetector schemaDetector = new SchemaDetector(formatProvider);
    Schema schema = schemaDetector.detectSchema(parquetFile.getAbsolutePath(), formatContext, Collections.emptyMap());
    Assert.assertEquals(expectedSchema, schema);
    Assert.assertTrue(formatContext.getFailureCollector().getValidationFailures().isEmpty());
  }

  @Test
  public void testPathFieldConflict() throws IOException {
    Configuration hConf = new Configuration();
    File parquetFile = new File(TMP_FOLDER.newFolder(), "test.parquet");
    Path parquetPath = new Path(parquetFile.toURI());
    Schema expectedSchema = Schema.recordOf("x",
                                            Schema.Field.of("id", Schema.of(Schema.Type.INT)),
                                            Schema.Field.of("name", Schema.of(Schema.Type.STRING)),
                                            Schema.Field.of("score", Schema.of(Schema.Type.DOUBLE)),
                                            Schema.Field.of("pathField", Schema.of(Schema.Type.STRING)));
    org.apache.avro.Schema avroSchema = new org.apache.avro.Schema.Parser().parse(expectedSchema.toString());
    GenericRecord record = new GenericRecordBuilder(avroSchema)
      .set("id", 0)
      .set("name", "alice")
      .set("score", 1.0d)
      .set("pathField", "value")
      .build();
    ParquetWriter<GenericRecord> parquetWriter =
      AvroParquetWriter.<GenericRecord>builder(HadoopOutputFile.fromPath(parquetPath, hConf))
        .withSchema(avroSchema)
        .build();
    parquetWriter.write(record);
    parquetWriter.close();

    ParquetInputFormatProvider.Conf conf = new ParquetInputFormatProvider.Conf("pathField");
    ParquetInputFormatProvider formatProvider = new ParquetInputFormatProvider(conf);
    FormatContext formatContext = new FormatContext(new MockFailureCollector(), null);
    SchemaDetector schemaDetector = new SchemaDetector(formatProvider);
    schemaDetector.detectSchema(parquetFile.getAbsolutePath(), formatContext, Collections.emptyMap());
    Assert.assertEquals(formatContext.getFailureCollector().getValidationFailures().size(), 1);
    ValidationFailure validationFailure = formatContext.getFailureCollector().getValidationFailures().get(0);
    List<ValidationFailure.Cause> actualCauses = validationFailure.getCauses();
    ValidationFailure.Cause expectedCause = new ValidationFailure.Cause();
    expectedCause.addAttribute(CauseAttributes.STAGE_CONFIG, "pathField");
    List<ValidationFailure.Cause> expectedCauses = new ArrayList<>();
    expectedCauses.add(expectedCause);
    Assert.assertEquals(expectedCauses, actualCauses);
  }

  @Test
  public void testSnappySchemaDetection() throws IOException {
    Configuration hConf = new Configuration();
    File parquetFile = new File(TMP_FOLDER.newFolder(), "snappy.parquet");
    Path parquetPath = new Path(parquetFile.toURI());
    Schema expectedSchema = Schema.recordOf("x",
                                            Schema.Field.of("id", Schema.of(Schema.Type.INT)),
                                            Schema.Field.of("name", Schema.of(Schema.Type.STRING)));
    org.apache.avro.Schema avroSchema = new org.apache.avro.Schema.Parser().parse(expectedSchema.toString());
    GenericRecord record = new GenericRecordBuilder(avroSchema)
      .set("id", 1)
      .set("name", "snappy-val")
      .build();

    try (ParquetWriter<GenericRecord> parquetWriter =
           AvroParquetWriter.<GenericRecord>builder(HadoopOutputFile.fromPath(parquetPath, hConf))
             .withSchema(avroSchema)
             .withCompressionCodec(CompressionCodecName.SNAPPY)
             .build()) {
      parquetWriter.write(record);
    }

    ParquetInputFormatProvider formatProvider =
      new ParquetInputFormatProvider(new ParquetInputFormatProvider.Conf());
    FormatContext formatContext = new FormatContext(new MockFailureCollector(), null);
    SchemaDetector schemaDetector = new SchemaDetector(formatProvider);
    Schema schema = schemaDetector.detectSchema(parquetFile.getAbsolutePath(), formatContext, Collections.emptyMap());
    Assert.assertEquals(expectedSchema, schema);
    Assert.assertTrue(formatContext.getFailureCollector().getValidationFailures().isEmpty());
  }

  @Test
  public void testParquetLogicalTypesAndInt96SchemaConversion() throws IOException {
    MessageType parquetSchema = Types.buildMessage()
      .required(PrimitiveType.PrimitiveTypeName.INT96).named("int96_ts")
      .required(PrimitiveType.PrimitiveTypeName.INT64)
        .as(LogicalTypeAnnotation.timestampType(false, LogicalTypeAnnotation.TimeUnit.MILLIS))
        .named("local_ts_millis")
      .required(PrimitiveType.PrimitiveTypeName.INT64)
        .as(LogicalTypeAnnotation.timestampType(false, LogicalTypeAnnotation.TimeUnit.MICROS))
        .named("local_ts_micros")
      .required(PrimitiveType.PrimitiveTypeName.INT64)
        .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MILLIS))
        .named("utc_ts_millis")
      .required(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY).length(16)
        .as(LogicalTypeAnnotation.uuidType())
        .named("uuid_col")
      .named("test_record");

    org.apache.avro.Schema avroSchema = new AvroSchemaConverter().convert(parquetSchema);
    Schema cdapSchema = new AvroToStructuredTransformer().convertSchema(avroSchema);

    Schema expected = Schema.recordOf(
      "test_record",
      Schema.Field.of("int96_ts", Schema.of(Schema.Type.BYTES)),
      Schema.Field.of("local_ts_millis", Schema.of(Schema.LogicalType.TIMESTAMP_MILLIS)),
      Schema.Field.of("local_ts_micros", Schema.of(Schema.LogicalType.TIMESTAMP_MICROS)),
      Schema.Field.of("utc_ts_millis", Schema.of(Schema.LogicalType.TIMESTAMP_MILLIS)),
      Schema.Field.of("uuid_col", Schema.of(Schema.Type.STRING)));
    Assert.assertEquals(expected, cdapSchema);
  }

  @Test
  public void testReadUuidColumn() throws Exception {
    Configuration hConf = new Configuration();
    File parquetFile = new File(TMP_FOLDER.newFolder(), "uuid.parquet");
    Path parquetPath = new Path(parquetFile.toURI());

    MessageType parquetSchema = Types.buildMessage()
      .required(PrimitiveType.PrimitiveTypeName.INT32).named("id")
      .required(PrimitiveType.PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).named("label")
      .optional(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY).length(16)
        .as(LogicalTypeAnnotation.uuidType())
        .named("uuid_col")
      .named("uuid_record");

    String expectedUuid = "550e8400-e29b-41d4-a716-446655440000";
    UUID uuid = UUID.fromString(expectedUuid);
    byte[] uuidBytes = ByteBuffer.allocate(16)
      .putLong(uuid.getMostSignificantBits())
      .putLong(uuid.getLeastSignificantBits())
      .array();

    SimpleGroupFactory groupFactory = new SimpleGroupFactory(parquetSchema);
    try (ParquetWriter<Group> writer =
           ExampleParquetWriter.builder(HadoopOutputFile.fromPath(parquetPath, hConf))
             .withType(parquetSchema)
             .withCompressionCodec(CompressionCodecName.SNAPPY)
             .build()) {
      writer.write(groupFactory.newGroup()
                     .append("id", 1)
                     .append("label", "row1")
                     .append("uuid_col", Binary.fromConstantByteArray(uuidBytes)));
      writer.write(groupFactory.newGroup()
                     .append("id", 2)
                     .append("label", "row2"));
    }

    // 1. Verify schema detection succeeds and maps UUID to nullable STRING
    ParquetInputFormatProvider.Conf conf = new ParquetInputFormatProvider.Conf();
    ParquetInputFormatProvider formatProvider = new ParquetInputFormatProvider(conf);
    FormatContext formatContext = new FormatContext(new MockFailureCollector(), null);
    SchemaDetector schemaDetector = new SchemaDetector(formatProvider);
    Schema detectedSchema = schemaDetector.detectSchema(
      parquetFile.getAbsolutePath(), formatContext, Collections.emptyMap());
    Schema expectedSchema = Schema.recordOf(
      "uuid_record",
      Schema.Field.of("id", Schema.of(Schema.Type.INT)),
      Schema.Field.of("label", Schema.of(Schema.Type.STRING)),
      Schema.Field.of("uuid_col", Schema.unionOf(Schema.of(Schema.Type.NULL), Schema.of(Schema.Type.STRING))));
    Assert.assertEquals(expectedSchema, detectedSchema);
    Assert.assertTrue(formatContext.getFailureCollector().getValidationFailures().isEmpty());

    // 2. Read via PathTrackingParquetInputFormat with configured CDAP schema (parquet.avro.read.schema set)
    ParquetInputFormatProvider.Conf readConf = new ParquetInputFormatProvider.Conf();
    readConf.schema = detectedSchema.toString();
    ParquetInputFormatProvider configuredProvider = new ParquetInputFormatProvider(readConf);
    Configuration jobConf = new Configuration(hConf);
    for (Map.Entry<String, String> entry : configuredProvider.getInputFormatConfiguration().entrySet()) {
      jobConf.set(entry.getKey(), entry.getValue());
    }
    assertUuidRecords(parquetFile, parquetPath, jobConf, expectedUuid);

    // 3. Read via PathTrackingParquetInputFormat without parquet.avro.read.schema (auto schema)
    assertUuidRecords(parquetFile, parquetPath, new Configuration(hConf), expectedUuid);
  }

  private void assertUuidRecords(File parquetFile, Path parquetPath, Configuration jobConf,
                                 String expectedUuid) throws Exception {
    PathTrackingParquetInputFormat inputFormat = new PathTrackingParquetInputFormat();
    FileSplit split = new FileSplit(parquetPath, 0, parquetFile.length(), null);
    TaskAttemptContext context = new TaskAttemptContextImpl(jobConf, new TaskAttemptID());
    try (RecordReader<NullWritable, StructuredRecord> reader =
           inputFormat.createRecordReader(split, context)) {
      reader.initialize(split, context);

      Assert.assertTrue(reader.nextKeyValue());
      StructuredRecord first = reader.getCurrentValue();
      Assert.assertEquals(Integer.valueOf(1), first.get("id"));
      Assert.assertEquals("row1", first.get("label"));
      Assert.assertEquals(expectedUuid, first.get("uuid_col"));

      Assert.assertTrue(reader.nextKeyValue());
      StructuredRecord second = reader.getCurrentValue();
      Assert.assertEquals(Integer.valueOf(2), second.get("id"));
      Assert.assertEquals("row2", second.get("label"));
      Assert.assertNull(second.get("uuid_col"));

      Assert.assertFalse(reader.nextKeyValue());
    }
  }

  @Test
  public void testReadNestedGroupAndUuidColumns() throws Exception {
    Configuration hConf = new Configuration();
    File parquetFile = new File(TMP_FOLDER.newFolder(), "nested_uuid.parquet");
    Path parquetPath = new Path(parquetFile.toURI());

    MessageType parquetSchema = Types.buildMessage()
      .required(PrimitiveType.PrimitiveTypeName.INT32).named("id")
      .requiredGroup()
        .required(PrimitiveType.PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).named("name")
        .required(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY).length(16)
          .as(LogicalTypeAnnotation.uuidType())
          .named("nested_uuid")
        .named("meta")
      .requiredList()
        .requiredElement(PrimitiveType.PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType())
        .named("tags")
      .named("nested_record");

    String expectedUuid = "550e8400-e29b-41d4-a716-446655440000";
    UUID uuid = UUID.fromString(expectedUuid);
    byte[] uuidBytes = ByteBuffer.allocate(16)
      .putLong(uuid.getMostSignificantBits())
      .putLong(uuid.getLeastSignificantBits())
      .array();

    SimpleGroupFactory groupFactory = new SimpleGroupFactory(parquetSchema);
    Group root = groupFactory.newGroup().append("id", 42);
    root.addGroup("meta")
      .append("name", "alpha")
      .append("nested_uuid", Binary.fromConstantByteArray(uuidBytes));
    Group tags = root.addGroup("tags");
    tags.addGroup("list").append("element", "t1");
    tags.addGroup("list").append("element", "t2");

    try (ParquetWriter<Group> writer =
           ExampleParquetWriter.builder(HadoopOutputFile.fromPath(parquetPath, hConf))
             .withType(parquetSchema)
             .withCompressionCodec(CompressionCodecName.SNAPPY)
             .build()) {
      writer.write(root);
    }

    // 1. Read without parquet.avro.read.schema (auto schema)
    assertNestedGroupAndUuidRecord(parquetFile, parquetPath, new Configuration(hConf), expectedUuid);

    // 2. Detect schema and read with parquet.avro.read.schema configured
    ParquetInputFormatProvider formatProvider = new ParquetInputFormatProvider(new ParquetInputFormatProvider.Conf());
    FormatContext formatContext = new FormatContext(new MockFailureCollector(), null);
    Schema detectedSchema = new SchemaDetector(formatProvider)
      .detectSchema(parquetFile.getAbsolutePath(), formatContext, Collections.emptyMap());
    Assert.assertTrue(formatContext.getFailureCollector().getValidationFailures().isEmpty());

    ParquetInputFormatProvider.Conf readConf = new ParquetInputFormatProvider.Conf();
    readConf.schema = detectedSchema.toString();
    Configuration jobConf = new Configuration(hConf);
    for (Map.Entry<String, String> entry : new ParquetInputFormatProvider(readConf)
      .getInputFormatConfiguration().entrySet()) {
      jobConf.set(entry.getKey(), entry.getValue());
    }
    assertNestedGroupAndUuidRecord(parquetFile, parquetPath, jobConf, expectedUuid);
  }

  private void assertNestedGroupAndUuidRecord(File parquetFile, Path parquetPath, Configuration jobConf,
                                              String expectedUuid) throws Exception {
    PathTrackingParquetInputFormat inputFormat = new PathTrackingParquetInputFormat();
    FileSplit split = new FileSplit(parquetPath, 0, parquetFile.length(), null);
    TaskAttemptContext context = new TaskAttemptContextImpl(jobConf, new TaskAttemptID());
    try (RecordReader<NullWritable, StructuredRecord> reader =
           inputFormat.createRecordReader(split, context)) {
      reader.initialize(split, context);
      Assert.assertTrue(reader.nextKeyValue());
      StructuredRecord record = reader.getCurrentValue();
      Assert.assertEquals(Integer.valueOf(42), record.get("id"));
      StructuredRecord meta = record.get("meta");
      Assert.assertNotNull(meta);
      Assert.assertEquals("alpha", meta.get("name"));
      Assert.assertEquals(expectedUuid, meta.get("nested_uuid"));
      List<StructuredRecord> actualTags = record.get("tags");
      Assert.assertNotNull(actualTags);
      Assert.assertEquals(2, actualTags.size());
      Assert.assertEquals("t1", actualTags.get(0).get("element"));
      Assert.assertEquals("t2", actualTags.get(1).get("element"));
      Assert.assertFalse(reader.nextKeyValue());
    }
  }
}
