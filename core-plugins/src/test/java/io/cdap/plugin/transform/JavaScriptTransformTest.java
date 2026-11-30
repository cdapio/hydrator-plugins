/*
 * Copyright © 2016-2019 Cask Data, Inc.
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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import io.cdap.cdap.api.common.Bytes;
import io.cdap.cdap.api.data.format.StructuredRecord;
import io.cdap.cdap.api.data.schema.Schema;
import io.cdap.cdap.api.exception.ErrorType;
import io.cdap.cdap.api.exception.ProgramFailureException;
import io.cdap.cdap.etl.api.InvalidEntry;
import io.cdap.cdap.etl.api.Lookup;
import io.cdap.cdap.etl.api.LookupConfig;
import io.cdap.cdap.etl.api.LookupProvider;
import io.cdap.cdap.etl.api.LookupTableConfig;
import io.cdap.cdap.etl.api.Transform;
import io.cdap.cdap.etl.api.TransformContext;
import io.cdap.cdap.etl.api.action.SettableArguments;
import io.cdap.cdap.etl.api.validation.CauseAttributes;
import io.cdap.cdap.etl.api.validation.ValidationException;
import io.cdap.cdap.etl.mock.common.MockEmitter;
import io.cdap.cdap.etl.mock.common.MockLookupProvider;
import io.cdap.cdap.etl.mock.common.MockPipelineConfigurer;
import io.cdap.cdap.etl.mock.transform.MockTransformContext;
import org.junit.Assert;
import org.junit.Test;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import javax.script.ScriptException;

/**
 * Test case for {@link JavaScriptTransform}.
 */
public class JavaScriptTransformTest {

  private static final Lookup<String> TEST_LOOKUP = new Lookup<String>() {
    @Override
    public String lookup(String key) {
      return key;
    }

    @Override
    public Map<String, String> lookup(String... keys) {
      Map<String, String> result = new HashMap<>();
      for (String key : keys) {
        result.put(key, key);
      }
      return result;
    }

    @Override
    public Map<String, String> lookup(Set<String> keys) {
      Map<String, String> result = new HashMap<>();
      for (String key : keys) {
        result.put(key, key);
      }
      return result;
    }
  };

  private static final Schema SCHEMA =
    Schema.recordOf("record",
                    Schema.Field.of("booleanField", Schema.of(Schema.Type.BOOLEAN)),
                    Schema.Field.of("intField", Schema.of(Schema.Type.INT)),
                    Schema.Field.of("longField", Schema.of(Schema.Type.LONG)),
                    Schema.Field.of("floatField", Schema.of(Schema.Type.FLOAT)),
                    Schema.Field.of("doubleField", Schema.of(Schema.Type.DOUBLE)),
                    Schema.Field.of("bytesField", Schema.of(Schema.Type.BYTES)),
                    Schema.Field.of("stringField", Schema.of(Schema.Type.STRING)),
                    Schema.Field.of("nullableField", Schema.nullableOf(Schema.of(Schema.Type.STRING))),
                    Schema.Field.of("mapField", Schema.mapOf(Schema.of(Schema.Type.STRING),
                                                             Schema.of(Schema.Type.INT))),
                    Schema.Field.of("arrayField", Schema.arrayOf(Schema.of(Schema.Type.STRING))),
                    Schema.Field.of("unionField", Schema.unionOf(Schema.of(Schema.Type.STRING),
                                                                 Schema.of(Schema.Type.INT))));
  private static final StructuredRecord RECORD1 = StructuredRecord.builder(SCHEMA)
    .set("booleanField", true)
    .set("intField", 28)
    .set("longField", 99L)
    .set("floatField", 2.71f)
    .set("doubleField", 3.14)
    .set("bytesField", Bytes.toBytes("foo"))
    .set("stringField", "bar")
    .set("nullableField", "baz")
    .set("mapField", ImmutableMap.of("foo", 13, "bar", 17))
    .set("arrayField", ImmutableList.of("foo", "bar", "baz"))
    .set("unionField", "hello")
    .build();
  private static final StructuredRecord RECORD2 = StructuredRecord.builder(SCHEMA)
    .set("booleanField", false)
    .set("intField", -28)
    .set("longField", -99L)
    .set("floatField", -2.71f)
    .set("doubleField", -3.14)
    .set("bytesField", ByteBuffer.wrap(Bytes.toBytes("hello")))
    .set("stringField", "world")
    .set("nullableField", null)
    .set("mapField", ImmutableMap.of())
    .set("arrayField", ImmutableList.of())
    .set("unionField", 3)
    .build();

  private static final Schema STRING_SCHEMA = Schema.recordOf(
    "record",
    Schema.Field.of("stringField", Schema.of(Schema.Type.STRING)));
  private static final StructuredRecord STRING_RECORD = StructuredRecord.builder(STRING_SCHEMA)
    .set("stringField", "zzz")
    .build();

  @Test
  public void testSimple() throws Exception {
    JavaScriptTransform.Config config = new JavaScriptTransform.Config(
      "function transform(x, emitter, context) { x.intField = x.intField * 1024; emitter.emit(x); }", null, null);
    Transform<StructuredRecord, StructuredRecord> transform = new JavaScriptTransform(config);
    transform.initialize(new MockTransformContext());

    MockEmitter<StructuredRecord> emitter = new MockEmitter<>();
    transform.transform(RECORD1, emitter);
    StructuredRecord output = emitter.getEmitted().get(0);

    // check record1
    Assert.assertEquals(SCHEMA, output.getSchema());
    Assert.assertTrue(output.get("booleanField"));
    Assert.assertEquals(28 * 1024, output.<Integer>get("intField").intValue());
    Assert.assertEquals(99L, output.<Long>get("longField").longValue());
    Assert.assertTrue(Math.abs(2.71f - (Float) output.get("floatField")) < 0.000001);
    Assert.assertTrue(Math.abs(3.14 - (Double) output.get("doubleField")) < 0.000001);
    Assert.assertArrayEquals(Bytes.toBytes("foo"), (byte[]) output.get("bytesField"));
    Assert.assertEquals("bar", output.get("stringField"));
    Assert.assertEquals("baz", output.get("nullableField"));
    Assert.assertEquals("hello", output.get("unionField"));
    Map<String, Integer> expectedMapField = ImmutableMap.of("foo", 13, "bar", 17);
    List<String> expectedListField = ImmutableList.of("foo", "bar", "baz");
    Assert.assertEquals(expectedMapField, output.get("mapField"));
    Assert.assertEquals(expectedListField, output.get("arrayField"));
    emitter.clear();

    // check record2
    transform.transform(RECORD2, emitter);
    output = emitter.getEmitted().get(0);
    Assert.assertEquals(SCHEMA, output.getSchema());
    Assert.assertFalse((Boolean) output.get("booleanField"));
    Assert.assertEquals(-28 * 1024, output.<Integer>get("intField").intValue());
    Assert.assertEquals(-99L, output.<Long>get("longField").longValue());
    Assert.assertTrue(Math.abs(-2.71f - (Float) output.get("floatField")) < 0.000001);
    Assert.assertTrue(Math.abs(-3.14 - (Double) output.get("doubleField")) < 0.000001);
    Assert.assertArrayEquals(Bytes.toBytes("hello"), (byte[]) output.get("bytesField"));
    Assert.assertEquals("world", output.get("stringField"));
    Assert.assertNull(output.get("nullableField"));
    Assert.assertEquals(3, output.<Integer>get("unionField").intValue());
    expectedMapField = ImmutableMap.of();
    expectedListField = ImmutableList.of();
    Assert.assertEquals(expectedMapField, output.get("mapField"));
    Assert.assertEquals(expectedListField, output.get("arrayField"));
  }

  @Test
  public void testSchemaValidation() throws Exception {
    Schema outputSchema = Schema.recordOf(
      "smallerSchema",
      Schema.Field.of("x", Schema.of(Schema.Type.INT)),
      Schema.Field.of("y", Schema.of(Schema.Type.LONG)));
    JavaScriptTransform.Config config = new JavaScriptTransform.Config(
      "function transform(input, emitter, context) { emitter.emit({ 'x':input.intField, 'y':input.longField }); }",
      outputSchema.toString(), null);

    Schema inputSchema = Schema.recordOf(
      "biggerSchema",
      Schema.Field.of("x", Schema.of(Schema.Type.INT)),
      Schema.Field.of("y", Schema.of(Schema.Type.LONG)),
      Schema.Field.of("z", Schema.of(Schema.Type.DOUBLE)));

    MockPipelineConfigurer configurer = new MockPipelineConfigurer(inputSchema, Collections.emptyMap());
    new JavaScriptTransform(config).configurePipeline(configurer);
    Assert.assertEquals(outputSchema, configurer.getOutputSchema());

    // if schame is null in config, then input schema is set as output schema
    config = new JavaScriptTransform.Config(
      "function transform(input, emitter, context) { emitter.emit({ 'x':input.intField, 'y':input.longField }); }",
      null, null);

    new JavaScriptTransform(config).configurePipeline(configurer);
    Assert.assertEquals(inputSchema, configurer.getOutputSchema());

  }

  @Test
  public void testLookup() throws Exception {
    JavaScriptTransform.Config config = new JavaScriptTransform.Config(
      "function transform(x, emitter, ctx) { " +
        "var single = ctx.getLookup('purchases').lookup('abc');" +
        "var batch = ctx.getLookup('purchases').lookup(['abc', 'sdf']);" +
        "x.stringField = '1_' + single + ' 2_' + batch['abc'] + batch['sdf'] + '::' + batch.abc;" +
        "emitter.emit(x);" +
        "}",
      null,
      new LookupConfig(
        ImmutableMap.of(
          "purchases", new LookupTableConfig(LookupTableConfig.TableType.DATASET))
      ));
    Transform<StructuredRecord, StructuredRecord> transform = new JavaScriptTransform(config);
    transform.initialize(new MockTransformContext("somestage",
                                                  new HashMap<String, String>(),
                                                  new MockLookupProvider(TEST_LOOKUP)));

    MockEmitter<StructuredRecord> emitter = new MockEmitter<>();
    transform.transform(STRING_RECORD, emitter);
    StructuredRecord output = emitter.getEmitted().get(0);

    // check record1
    Assert.assertEquals(STRING_SCHEMA, output.getSchema());
    Assert.assertEquals("1_abc 2_abcsdf::abc", output.get("stringField"));
  }

  @Test
  public void testArguments() throws Exception {
    Schema schema = Schema.recordOf("x", Schema.Field.of("x", Schema.of(Schema.Type.INT)));
    JavaScriptTransform.Config config = new JavaScriptTransform.Config(
      "function transform(input, emitter, context) { " +
        "var multiplier = context.getArguments().get('multiplier');" +
        "emitter.emit({\"x\": input.x * multiplier});" +
        " }",
      schema.toString(), null);
    JavaScriptTransform transform = new JavaScriptTransform(config);
    MockTransformContext transformContext = new MockTransformContext("stage", ImmutableMap.of("multiplier", "5"));
    transform.initialize(transformContext);

    MockEmitter<StructuredRecord> emitter = new MockEmitter<>();
    transform.transform(StructuredRecord.builder(schema).set("x", 2).build(), emitter);

    Assert.assertEquals(ImmutableList.of(StructuredRecord.builder(schema).set("x", 10).build()), emitter.getEmitted());
  }

  @Test
  public void testEmitAlerts() throws Exception {
    JavaScriptTransform.Config config = new JavaScriptTransform.Config(
      "function transform(input, emitter, context) { " +
        "emitter.emitAlert({'x': input.x + ''});" +
        " }",
      null, null);
    JavaScriptTransform transform = new JavaScriptTransform(config);
    MockTransformContext transformContext = new MockTransformContext();
    transform.initialize(transformContext);

    Schema schema = Schema.recordOf("x", Schema.Field.of("x", Schema.of(Schema.Type.INT)));
    MockEmitter<StructuredRecord> emitter = new MockEmitter<>();
    transform.transform(StructuredRecord.builder(schema).set("x", 2).build(), emitter);

    Assert.assertEquals(ImmutableList.of(ImmutableMap.of("x", "2")), emitter.getAlerts());
  }

  @Test
  public void testEmitErrors() throws Exception {
    Schema inputSchema = Schema.recordOf(
      "smallerSchema",
      Schema.Field.of("x", Schema.of(Schema.Type.INT)));
    Schema outputSchema = Schema.recordOf(
      "smallerSchema",
      Schema.Field.of("x", Schema.of(Schema.Type.INT)),
      Schema.Field.of("y", Schema.of(Schema.Type.INT)));

    JavaScriptTransform.Config config = new JavaScriptTransform.Config(
      "function transform(input, emitter, context) { " +
        "emitter.emit({\"x\":input['x'], \"y\":input['x']+5});" +
        "emitter.emitError({\"errorCode\":31, \"errorMsg\":\"error!\", \"invalidRecord\": input});" +
        " }",
       outputSchema.toString(), null);
    JavaScriptTransform transform = new JavaScriptTransform(config);
    transform.initialize(new MockTransformContext());
    transform.setErrorSchema(inputSchema);

    StructuredRecord inputRecord = StructuredRecord.builder(inputSchema)
      .set("x", 25)
      .build();

    MockEmitter<StructuredRecord> emitter = new MockEmitter<>();
    transform.transform(inputRecord, emitter);
    Assert.assertEquals(1, emitter.getEmitted().size());
    Assert.assertEquals(1, emitter.getErrors().size());

    InvalidEntry<StructuredRecord> invalidEntry = emitter.getErrors().get(0);
    Assert.assertEquals(31, invalidEntry.getErrorCode());
    Assert.assertEquals("error!", invalidEntry.getErrorMsg());
    Assert.assertEquals(25, invalidEntry.getInvalidRecord().<Integer>get("x").intValue());
    Assert.assertNull(invalidEntry.getInvalidRecord().get("y"));
  }

  @Test
  public void testDropAndRename() throws Exception {
    Schema outputSchema = Schema.recordOf(
      "smallerSchema",
      Schema.Field.of("x", Schema.of(Schema.Type.INT)),
      Schema.Field.of("y", Schema.of(Schema.Type.LONG)));
    JavaScriptTransform.Config config = new JavaScriptTransform.Config(
      "function transform(input, emitter, context) { var returnMap = {}; " +
        "returnMap['x'] = input.intField; " +
        "returnMap['y'] = input.longField; " +
        "emitter.emit(returnMap); }",
      outputSchema.toString(), null);
    Transform<StructuredRecord, StructuredRecord> transform = new JavaScriptTransform(config);
    transform.initialize(new MockTransformContext());

    MockEmitter<StructuredRecord> emitter = new MockEmitter<>();
    transform.transform(RECORD1, emitter);
    StructuredRecord output = emitter.getEmitted().get(0);
    Assert.assertEquals(outputSchema, output.getSchema());
    Assert.assertEquals(28, output.<Integer>get("x").intValue());
    Assert.assertEquals(99L, output.<Long>get("y").longValue());
  }

  @Test
  public void testComplex() throws Exception {
    Schema inner2Schema = Schema.recordOf(
      "inner2",
      Schema.Field.of("name", Schema.of(Schema.Type.STRING)),
      Schema.Field.of("val", Schema.of(Schema.Type.DOUBLE))
    );
    Schema inner1Schema = Schema.recordOf(
      "inner1",
      Schema.Field.of("list",
                      Schema.arrayOf(Schema.mapOf(
                                       Schema.of(Schema.Type.STRING), inner2Schema)
                      ))
    );
    Schema schema = Schema.recordOf(
      "complex",
      Schema.Field.of("num", Schema.of(Schema.Type.INT)),
      Schema.Field.of("inner1", inner1Schema)
    );

    /*
    {
      "complex": {
        "num": 8,
        "inner1": {
          "list": [
            "map": {
              "p": {
                "name": "pi",
                "val": 3.14
              },
              "e": {
                "name": "e",
                "val": 2.71
              }
            }
          ]
        }
      }
    }
    */
    StructuredRecord pi = StructuredRecord.builder(inner2Schema).set("name", "pi").set("val", 3.14).build();
    StructuredRecord e = StructuredRecord.builder(inner2Schema).set("name", "e").set("val", 2.71).build();
    StructuredRecord inner1 = StructuredRecord.builder(inner1Schema)
      .set("list", Lists.newArrayList(ImmutableMap.of("p", pi, "e", e)))
      .build();
    StructuredRecord input = StructuredRecord.builder(schema)
      .set("num", 8)
      .set("inner1", inner1)
      .build();

    Schema outputSchema = Schema.recordOf("output", Schema.Field.of("x", Schema.of(Schema.Type.DOUBLE)));
    JavaScriptTransform.Config config = new JavaScriptTransform.Config(
      "function transform(input, emitter, context) {\n" +
        "  var pi = input.inner1.list[0].p;\n" +
        "  var e = input.inner1.list[0].e;\n" +
        "  var val = power(pi.val, 3) + power(e.val, 2);\n" +
        "  print(pi); print(e);\n print(context);\n" +
        "  context.getMetrics().count(\"script.transform.count\", 1);\n" +
        "  context.getMetrics().pipelineCount(\"script.transform.count\", 1);\n" +
        "  context.getLogger().info(\"Log test from Script Transform\");\n" +
        "  emitter.emit({ 'x':val });\n" +
        "}" +
        "function power(x, y) { \n" +
        "  var ans = 1; \n" +
        "  for (i = 0; i < y; i++) { \n" +
        "    ans = ans * x;\n" +
        "  }\n" +
        "  return ans;\n" +
        "}",
      outputSchema.toString(), null);
    Transform<StructuredRecord, StructuredRecord> transform = new JavaScriptTransform(config);
    MockTransformContext mockContext = new MockTransformContext("transform.1");
    transform.initialize(mockContext);

    MockEmitter<StructuredRecord> emitter = new MockEmitter<>();
    transform.transform(input, emitter);
    StructuredRecord output = emitter.getEmitted().get(0);
    Assert.assertEquals(outputSchema, output.getSchema());
    Assert.assertTrue(Math.abs(2.71 * 2.71 + 3.14 * 3.14 * 3.14 - (Double) output.get("x")) < 0.000001);
    Assert.assertEquals(1, mockContext.getMockMetrics().getCount("script.transform.count"));
    Assert.assertEquals(1, mockContext.getMockMetrics().getPipelineCount("transform.1.script.transform.count"));
  }

  @Test
  public void testDecimalTransform() throws Exception {
    Schema outputSchema = Schema.recordOf("test",
      Schema.Field.of("pie", Schema.decimalOf(3, 2)),
      Schema.Field.of("int_pie", Schema.decimalOf(1, 0)),
      Schema.Field.of("long_pie", Schema.decimalOf(10, 0))
    );
    Schema inputSchema = Schema.recordOf("test",
      Schema.Field.of("pie", Schema.decimalOf(3, 2)),
      Schema.Field.of("int_pie", Schema.decimalOf(1, 0)),
      Schema.Field.of("long_pie", Schema.decimalOf(10, 0))
    );
    StructuredRecord input = StructuredRecord.builder(inputSchema)
      .setDecimal("pie", new BigDecimal("3.14"))
      .setDecimal("int_pie", new BigDecimal("3"))
      .setDecimal("long_pie", new BigDecimal("3147483647")
    ).build();
    JavaScriptTransform.Config config = new JavaScriptTransform.Config(
      "function transform(input, emitter, context) { emitter.emit(input); }", outputSchema.toString(), null);
    Transform<StructuredRecord, StructuredRecord> transform = new JavaScriptTransform(config);
    transform.initialize(new MockTransformContext());
    MockEmitter<StructuredRecord> emitter = new MockEmitter<>();
    transform.transform(input, emitter);
    StructuredRecord output = emitter.getEmitted().get(0);
    Assert.assertEquals(outputSchema, output.getSchema());
    Assert.assertEquals(input.getDecimal("pie"), output.getDecimal("pie"));
    Assert.assertEquals(input.getDecimal("int_pie"), output.getDecimal("int_pie"));
    Assert.assertEquals(input.getDecimal("long_pie"), output.getDecimal("long_pie"));
  }

  @Test
  public void testPreviewAllowsSafeStandardLibraryClasses() throws Exception {
    String dataTypesAndStringsScript =
      "function transform(input, emitter, context) {\n" +
        "  var JBoolean = Java.type('java.lang.Boolean'), JByte = Java.type('java.lang.Byte');\n" +
        "  var JChar = Java.type('java.lang.Character'), JDouble = Java.type('java.lang.Double');\n" +
        "  var JFloat = Java.type('java.lang.Float'), JInt = Java.type('java.lang.Integer');\n" +
        "  var JLong = Java.type('java.lang.Long'), JShort = Java.type('java.lang.Short');\n" +
        "  var JString = Java.type('java.lang.String'), SB = Java.type('java.lang.StringBuilder');\n" +
        "  var SJ = Java.type('java.util.StringJoiner');\n" +
        "  var out = [\n" +
        "    JBoolean.valueOf('true'), JByte.parseByte('7'), JChar.toUpperCase(97),\n" +
        "    JDouble.parseDouble('3.5'), JFloat.parseFloat('1.5'), JInt.parseInt('42'),\n" +
        "    JLong.parseLong('9007199254740993'), JShort.parseShort('12'),\n" +
        "    new JString('hi').toUpperCase(), new SB('a').append('b').toString(),\n" +
        "    new SJ(',').add('x').add('y').toString()\n" +
        "  ];\n" +
        "  emitter.emit({ 'stringField': out.join('|') });\n" +
        "}";
    Assert.assertEquals(
      "true|7|65|3.5|1.5|42|9007199254740993|12|HI|ab|x,y",
      runTransform(dataTypesAndStringsScript, null, new PreviewMockTransformContext(), STRING_RECORD)
        .getEmitted().get(0).get("stringField"));

    String mathTimeAndUtilsScript =
      "function transform(input, emitter, context) {\n" +
        "  var JMath = Java.type('java.lang.Math');\n" +
        "  var BD = Java.type('java.math.BigDecimal'), BI = Java.type('java.math.BigInteger');\n" +
        "  var MC = Java.type('java.math.MathContext'), RM = Java.type('java.math.RoundingMode');\n" +
        "  var ZDT = Java.type('java.time.ZonedDateTime'), LD = Java.type('java.time.LocalDate');\n" +
        "  var LT = Java.type('java.time.LocalTime'), LDT = Java.type('java.time.LocalDateTime');\n" +
        "  var ODT = Java.type('java.time.OffsetDateTime'), Instant = Java.type('java.time.Instant');\n" +
        "  var ZoneId = Java.type('java.time.ZoneId'), ZoneOffset = Java.type('java.time.ZoneOffset');\n" +
        "  var Duration = Java.type('java.time.Duration'), Period = Java.type('java.time.Period');\n" +
        "  var DTF = Java.type('java.time.format.DateTimeFormatter');\n" +
        "  var ChronoUnit = Java.type('java.time.temporal.ChronoUnit');\n" +
        "  var Arrays = Java.type('java.util.Arrays'), Collections = Java.type('java.util.Collections');\n" +
        "  var UUID = Java.type('java.util.UUID'), Base64 = Java.type('java.util.Base64');\n" +
        "  var JString = Java.type('java.lang.String');\n" +
        "  var b64 = Base64.getEncoder().encodeToString(new JString('hello world').getBytes('UTF-8'));\n" +
        "  var decStr = new JString(Base64.getDecoder().decode(b64), 'UTF-8');\n" +
        "  var out = [\n" +
        "    JMath.abs(-42),\n" +
        "    new BD('0.1').add(new BD('0.2')).toPlainString(),\n" +
        "    new BD('10').divide(new BD('3'), new MC(4, RM.HALF_UP)).toPlainString(),\n" +
        "    new BI('12345678901234567890').add(BI.ONE).toString(),\n" +
        "    Instant.parse('2026-01-15T12:00:00Z').atZone(ZoneId.of('Asia/Kolkata'))" +
        ".format(DTF.ofPattern('yyyy-MM-dd HH:mm XXX')),\n" +
        "    ZDT.parse('2026-01-15T12:00:00+05:30').withZoneSameInstant(ZoneOffset.UTC).toLocalTime().toString(),\n" +
        "    ODT.parse('2026-01-15T12:00:00+05:30').getOffset().toString(),\n" +
        "    LT.of(14, 30).toString(),\n" +
        "    LDT.of(2026, 1, 15, 10, 30).toString(),\n" +
        "    ChronoUnit.DAYS.between(LD.of(2026, 1, 1), LD.of(2026, 1, 11)),\n" +
        "    Period.between(LD.of(2026, 1, 1), LD.of(2026, 3, 1)).getMonths(),\n" +
        "    Duration.between(Instant.parse('2026-01-01T00:00:00Z')," +
        " Instant.parse('2026-01-11T00:00:00Z')).toDays(),\n" +
        "    Arrays.asList('a', 'b').size(),\n" +
        "    Collections.singletonMap('k', 'v').get('k'),\n" +
        "    UUID.fromString('550e8400-e29b-41d4-a716-446655440000').version(),\n" +
        "    UUID.randomUUID().toString().length(),\n" +
        "    b64, decStr\n" +
        "  ];\n" +
        "  emitter.emit({ 'stringField': out.join('|') });\n" +
        "}";
    Assert.assertEquals(
      "42|0.3|3.333|12345678901234567891|2026-01-15 17:30 +05:30|06:30|+05:30|14:30|2026-01-15T10:30"
        + "|10|2|10|2|v|4|36|aGVsbG8gd29ybGQ=|hello world",
      runTransform(mathTimeAndUtilsScript, null, new PreviewMockTransformContext(), STRING_RECORD)
        .getEmitted().get(0).get("stringField"));
  }

  @Test
  public void testPreviewBlocksDisallowedJavaClasses() throws Exception {
    Map<String, String> blockedCases = ImmutableMap.<String, String>builder()
      .put("Java.type('java.net.URL')", "java.net.URL")
      .put("new java.net.URL('http://169.254.169.254/')", "java.net.URL")
      .put("new Packages.java.lang.ProcessBuilder(['echo', 'hi'])", "java.lang.ProcessBuilder")
      .put("java.lang.Runtime.getRuntime()", "java.lang.Runtime")
      .put("Java.type('java.lang.Runtime').getRuntime().availableProcessors()", "java.lang.Runtime")
      .put("Java.type('java.lang.System').getProperty('java.version')", "java.lang.System")
      .put("new (Java.type('java.io.File'))('/tmp').getPath()", "java.io.File")
      .put("Java.type('java.nio.file.Files')", "java.nio.file.Files")
      .put("Java.type('javax.script.ScriptEngineManager')", "javax.script.ScriptEngineManager")
      .put("new (Java.type('java.net.URL[]'))(1).length", "java.net.URL")
      .put("Java.type('java.security.MessageDigest').getInstance('SHA-256')", "java.security.MessageDigest")
      .put("Java.type('javax.crypto.Mac').getInstance('HmacSHA256')", "javax.crypto.Mac")
      .put("new (Java.type('java.security.SecureRandom'))()", "java.security.SecureRandom")
      .put("Java.type('java.util.TimeZone').getDefault()", "java.util.TimeZone")
      .put("Java.type('java.util.Locale').getDefault()", "java.util.Locale")
      .put("new (Java.type('java.util.HashMap'))()", "java.util.HashMap")
      .put("Java.type('java.net.URLEncoder').encode('a b', 'UTF-8')", "java.net.URLEncoder")
      .put("Java.type('java.util.regex.Pattern').compile('a')", "java.util.regex.Pattern")
      .build();

    for (Map.Entry<String, String> entry : blockedCases.entrySet()) {
      String script = "function transform(input, emitter, context) { input.stringField = String("
        + entry.getKey() + "); emitter.emit(input); }";
      assertPreviewBlockedClass(script, entry.getValue());
    }
  }

  @Test
  public void testPreviewTopLevelInitErrors() {
    ValidationException classErr = Assert.assertThrows(
      ValidationException.class,
      () -> initializeTransform(
        "var URL = Java.type('java.net.URL');\nfunction transform(i, e, c) { e.emit(i); }",
        null, new PreviewMockTransformContext()));
    Assert.assertEquals(ErrorType.USER, classErr.getErrorType());
    assertHasFailureForConfigProperty(classErr, "script");
    Assert.assertTrue(classErr.getMessage().contains("java.net.URL"));
    Assert.assertTrue(classErr.getMessage().toLowerCase(Locale.ROOT).contains("not allowed during pipeline preview"));

    ValidationException reflErr = Assert.assertThrows(
      ValidationException.class,
      () -> initializeTransform(
        "new (Java.type('java.math.BigDecimal'))('1').getClass().getClassLoader();\n"
          + "function transform(i, e, c) { e.emit(i); }",
        null, new PreviewMockTransformContext()));
    Assert.assertEquals(ErrorType.USER, reflErr.getErrorType());
    assertHasFailureForConfigProperty(reflErr, "script");
    String reflLower = reflErr.getMessage().toLowerCase(Locale.ROOT);
    Assert.assertTrue("Expected Nashorn reflection error, got: " + reflErr.getMessage(),
                      reflLower.contains("reflection") && reflLower.contains("class filter"));

    Assert.assertThrows(
      NumberFormatException.class,
      () -> initializeTransform(
        "new (Java.type('java.math.BigDecimal'))('not-a-number');\nfunction transform(i, e, c) { e.emit(i); }",
        null, new PreviewMockTransformContext()));
  }

  @Test
  public void testConfigurePipelineCompilesSyntaxWithoutExecutingScript() {
    // Top-level non-allowlisted Java classes compile cleanly so production deploys are not broken.
    MockPipelineConfigurer configurer = new MockPipelineConfigurer(STRING_SCHEMA, Collections.emptyMap());
    new JavaScriptTransform(new JavaScriptTransform.Config(
      "var P = Java.type('java.util.regex.Pattern');\n"
        + "var M = Java.type('java.util.HashMap');\n"
        + "function transform(i, e, c) { e.emit(i); }", null, null))
      .configurePipeline(configurer);
    Assert.assertEquals(STRING_SCHEMA, configurer.getOutputSchema());

    // Top-level infinite loop does not execute during configurePipeline().
    MockPipelineConfigurer loopConfigurer = new MockPipelineConfigurer(STRING_SCHEMA, Collections.emptyMap());
    new JavaScriptTransform(new JavaScriptTransform.Config(
      "while (true) {}\nfunction transform(i, e, c) { e.emit(i); }", null, null))
      .configurePipeline(loopConfigurer);
    Assert.assertEquals(STRING_SCHEMA, loopConfigurer.getOutputSchema());

    // JavaScript syntax errors are still caught and reported on the script config property.
    ValidationException syntaxErr = Assert.assertThrows(
      ValidationException.class,
      () -> new JavaScriptTransform(new JavaScriptTransform.Config(
        "function transform( { broken", null, null))
        .configurePipeline(new MockPipelineConfigurer(STRING_SCHEMA, Collections.emptyMap())));
    assertHasFailureForConfigProperty(syntaxErr, "script");

    // Invalid output schema is still caught and reported on the schema config property.
    ValidationException schemaErr = Assert.assertThrows(
      ValidationException.class,
      () -> new JavaScriptTransform(new JavaScriptTransform.Config(
        "function transform(i, e, c) { e.emit(i); }", "{not-json", null))
        .configurePipeline(new MockPipelineConfigurer(STRING_SCHEMA, Collections.emptyMap())));
    assertHasFailureForConfigProperty(schemaErr, "schema");
  }

  @Test
  public void testPreviewSealsLoggerAndArgumentsHostObjects() throws Exception {
    // Confirm the test JVM uses Logback underneath so logger-facade tests are non-vacuous.
    Assert.assertNotNull(LoggerFactory.getLogger(JavaScriptTransform.class).getClass().getMethod("getLoggerContext"));

    assertPreviewBlockedWithMessage(
      "function transform(i, e, c) { c.getLogger().getLoggerContext(); e.emit(i); }",
      "getLoggerContext");
    assertPreviewBlockedWithMessage(
      "function transform(i, e, c) { c.getLogger().detachAndStopAllAppenders(); e.emit(i); }",
      "detachAndStopAllAppenders");

    PreviewMockTransformContext setCtx = new PreviewMockTransformContext(
      "preview.stage", ImmutableMap.of("multiplier", "5"), new MockLookupProvider(TEST_LOOKUP));
    Assert.assertTrue("Expected mutable SettableArguments in mock context",
                      setCtx.getArguments() instanceof SettableArguments);

    JavaScriptTransform setTransform = initializeTransform(
      "function transform(i, e, c) { c.getArguments().set('k', 'v'); e.emit(i); }", null, setCtx);
    ProgramFailureException setErr = Assert.assertThrows(
      ProgramFailureException.class, () -> setTransform.transform(STRING_RECORD, new MockEmitter<>()));
    Assert.assertEquals(ErrorType.USER, setErr.getErrorType());
    Assert.assertTrue(setErr.getMessage().contains("set"));
    Assert.assertFalse(setCtx.getArguments().has("k"));

    JavaScriptTransform iterRemoveTransform = initializeTransform(
      "function transform(i, e, c) { var it = c.getArguments().iterator(); it.next(); it.remove(); e.emit(i); }",
      null, setCtx);
    ProgramFailureException iterErr = Assert.assertThrows(
      ProgramFailureException.class, () -> iterRemoveTransform.transform(STRING_RECORD, new MockEmitter<>()));
    Assert.assertEquals(ErrorType.USER, iterErr.getErrorType());
    Assert.assertTrue("Expected UnsupportedOperationException, got: " + iterErr.getCause(),
                      iterErr.getCause() instanceof UnsupportedOperationException);
    Assert.assertEquals("5", setCtx.getArguments().get("multiplier"));
  }

  @Test
  public void testPreviewBlocksEscapeGlobalsAndReflectionAndAllowsLegacySyntax() throws Exception {
    assertPreviewBlockedWithMessage(
      "function transform(i, e, ctx) { i.stringField = String(engine.getFactory().getScriptEngine().eval('1')); "
        + "e.emit(i); }", "engine");
    assertPreviewBlockedWithMessage(
      "function transform(i, e, ctx) { i.stringField = String(context.getWriter()); e.emit(i); }", "context");

    MockEmitter<StructuredRecord> typeofEmitter = runTransform(
      "function transform(i, e, ctx) {\n"
        + "  var t = [typeof engine, typeof context, Function('return typeof engine')()];\n"
        + "  delete this.engine;\n"
        + "  t.push(typeof engine);\n"
        + "  i.stringField = t.join(',');\n"
        + "  e.emit(i);\n"
        + "}",
      null, new PreviewMockTransformContext(), STRING_RECORD);
    Assert.assertEquals("undefined,undefined,undefined,undefined",
                        typeofEmitter.getEmitted().get(0).get("stringField"));

    // Guard load/quit/exit against live network calls or JVM exit if sandbox regresses.
    assertPreviewBlockedWithMessage(
      "function transform(i, e, c) { if (typeof load === 'function') { e.emit(i); return; } "
        + "load('http://169.254.169.254/'); e.emit(i); }", "load");
    assertPreviewBlockedWithMessage(
      "function transform(i, e, c) { i.stringField = String("
        + "loadWithNewGlobal({ name: 'probe.js', script: 'typeof quit' })); e.emit(i); }", "loadWithNewGlobal");
    assertPreviewBlockedWithMessage(
      "function transform(i, e, c) { if (typeof quit === 'function') { e.emit(i); return; } quit(); e.emit(i); }",
      "quit");
    assertPreviewBlockedWithMessage(
      "function transform(i, e, c) { if (typeof exit === 'function') { e.emit(i); return; } exit(); e.emit(i); }",
      "exit");

    assertPreviewBlockedReflection(
      "function transform(i, e, c) { i.stringField = String(e.getClass().getClassLoader()); e.emit(i); }");
    assertPreviewBlockedReflection(
      "function transform(i, e, c) { i.stringField = String(c.getClass().getClassLoader()); e.emit(i); }");

    // Legacy Nashorn syntax extensions (e.g. expression closures) remain supported in Preview.
    MockEmitter<StructuredRecord> legacyEmitter = runTransform(
      "var dbl = function(x) x * 2;\nfunction transform(i, e, c) { i.stringField = String(dbl(21)); e.emit(i); }",
      null, new PreviewMockTransformContext(), STRING_RECORD);
    Assert.assertEquals("42", legacyEmitter.getEmitted().get(0).get("stringField"));
  }

  @Test
  public void testPreviewAllowsTopLevelCommonVariableAndFunctionNames() throws Exception {
    MockEmitter<StructuredRecord> sloppyEmitter = runTransform(
      "var input = 'ok';\nvar Debug = true;\nfunction echo(x) { return x; }\n"
        + "function transform(rec, e, ctx) {\n"
        + "  rec.stringField = input + ':' + Debug + ':' + echo('echoed'); e.emit(rec);\n}",
      null, new PreviewMockTransformContext(), STRING_RECORD);
    Assert.assertEquals("ok:true:echoed", sloppyEmitter.getEmitted().get(0).get("stringField"));

    MockEmitter<StructuredRecord> strictEmitter = runTransform(
      "'use strict';\nvar context = 'strict-ok';\n"
        + "function transform(rec, e, ctx) { rec.stringField = context; e.emit(rec); }",
      null, new PreviewMockTransformContext(), STRING_RECORD);
    Assert.assertEquals("strict-ok", strictEmitter.getEmitted().get(0).get("stringField"));
  }

  @Test
  public void testPreviewHostContextMembers() throws Exception {
    LookupConfig lookupConfig = new LookupConfig(
      ImmutableMap.of("purchases", new LookupTableConfig(LookupTableConfig.TableType.DATASET)));
    String script =
      "function transform(input, emitter, context) {\n" +
        "  print('preview print check');\n" +
        "  var log = context.getLogger();\n" +
        "  log.info('msg');\n" +
        "  log.debug('d {}', 1);\n" +
        "  log.info('i {} {}', 1, 2);\n" +
        "  log.warn('w {} {} {}', 1, 2, 3);\n" +
        "  log.error('e');\n" +
        "  context.getMetrics().count('preview.metric', 1);\n" +
        "  context.getMetrics().pipelineCount('preview.metric', 1);\n" +
        "  var args = context.getArguments();\n" +
        "  var single = context.getLookup('purchases').lookup('abc');\n" +
        "  var batch = context.getLookup('purchases').lookup(['abc', 'sdf']);\n" +
        "  emitter.emit({ 'stringField': single + ':' + batch.abc + ',' + batch['sdf'] + ':' " +
        "+ args.has('multiplier') + ':' + args.get('multiplier') + ':'\n" +
        "    + (typeof log.isInfoEnabled() === 'boolean') });\n" +
        "  emitter.emitAlert({ 'alertKey': 'alertVal' });\n" +
        "  emitter.emitError({ 'errorCode': 42, 'errorMsg': 'preview err', 'invalidRecord': input });\n" +
        "}";
    JavaScriptTransform transform = new JavaScriptTransform(new JavaScriptTransform.Config(script, null, lookupConfig));
    PreviewMockTransformContext previewCtx = new PreviewMockTransformContext(
      "preview.stage", ImmutableMap.of("multiplier", "5"), new MockLookupProvider(TEST_LOOKUP));
    transform.initialize(previewCtx);
    transform.setErrorSchema(STRING_SCHEMA);

    MockEmitter<StructuredRecord> emitter = new MockEmitter<>();
    transform.transform(STRING_RECORD, emitter);
    Assert.assertEquals("abc:abc,sdf:true:5:true", emitter.getEmitted().get(0).get("stringField"));
    Assert.assertEquals(ImmutableList.of(ImmutableMap.of("alertKey", "alertVal")), emitter.getAlerts());
    Assert.assertEquals(42, emitter.getErrors().get(0).getErrorCode());
    Assert.assertEquals(1, previewCtx.getMockMetrics().getCount("preview.metric"));
    Assert.assertEquals(1, previewCtx.getMockMetrics().getPipelineCount("preview.stage.preview.metric"));
  }

  @Test
  public void testPreviewOrdinaryJsTypeErrorNotMisclassified() throws Exception {
    List<String> scripts = ImmutableList.of(
      "function transform(i, e, c) { var a = null; a.foo(); e.emit(i); }",
      "function transform(i, e, c) { new java.math.BigDecimal('1'); var a = null; a.foo(); e.emit(i); }",
      "function transform(i, e, c) { try { Java.type('java.net.URL'); } catch (ignored) {} "
        + "var a = null; a.foo(); e.emit(i); }"
    );
    for (String script : scripts) {
      JavaScriptTransform transform = initializeTransform(script, null, new PreviewMockTransformContext());
      ProgramFailureException thrown = Assert.assertThrows(
        ProgramFailureException.class, () -> transform.transform(STRING_RECORD, new MockEmitter<>()));
      Assert.assertEquals(ErrorType.USER, thrown.getErrorType());
      String msg = thrown.getMessage();
      Assert.assertTrue("Expected TypeError for script: " + script + ", got: " + msg, msg.contains("TypeError"));
      Assert.assertFalse("Must not misclassify ordinary JS error: " + msg,
                         msg.toLowerCase(Locale.ROOT).contains("not allowed during pipeline preview"));
    }
  }

  @Test
  public void testActualPipelineRunAllowsAllJavaClassesAndSyntaxExtensions() throws Exception {
    Schema outputSchema = Schema.recordOf(
      "actualRunOutput",
      Schema.Field.of("urlHost", Schema.of(Schema.Type.STRING)),
      Schema.Field.of("javaVersionPresent", Schema.of(Schema.Type.BOOLEAN)),
      Schema.Field.of("fileName", Schema.of(Schema.Type.STRING)),
      Schema.Field.of("digestAlg", Schema.of(Schema.Type.STRING)),
      Schema.Field.of("intVal", Schema.of(Schema.Type.INT)),
      Schema.Field.of("packagesHost", Schema.of(Schema.Type.STRING)),
      Schema.Field.of("exprClosure", Schema.of(Schema.Type.INT)));

    String script =
      "var dbl = function(v) v * 2;\n" +
        "function transform(input, emitter, context) {\n" +
        "  var u = new (Java.type('java.net.URL'))('http://example.com/path');\n" +
        "  var jver = Java.type('java.lang.System').getProperty('java.version');\n" +
        "  var f = new (Java.type('java.io.File'))('/tmp');\n" +
        "  var md = Java.type('java.security.MessageDigest').getInstance('SHA-256');\n" +
        "  var iv = Java.type('java.lang.Integer').valueOf('7').intValue();\n" +
        "  var pu = new Packages.java.net.URL('http://packages.example.com/p');\n" +
        "  emitter.emit({ 'urlHost': u.getHost(), 'javaVersionPresent': jver != null && jver.length() > 0, " +
        "'fileName': f.getName(), 'digestAlg': md.getAlgorithm(), 'intVal': iv, " +
        "'packagesHost': pu.getHost(), 'exprClosure': dbl(21) });\n" +
        "}";

    for (TransformContext ctx : ImmutableList.of(new MockTransformContext(), new NonPreviewMockTransformContext())) {
      StructuredRecord output = runTransform(script, outputSchema, ctx, STRING_RECORD).getEmitted().get(0);
      Assert.assertEquals("example.com", output.get("urlHost"));
      Assert.assertTrue(output.get("javaVersionPresent"));
      Assert.assertEquals("tmp", output.get("fileName"));
      Assert.assertEquals("SHA-256", output.get("digestAlg"));
      Assert.assertEquals(7, output.<Integer>get("intVal").intValue());
      Assert.assertEquals("packages.example.com", output.get("packagesHost"));
      Assert.assertEquals(42, output.<Integer>get("exprClosure").intValue());
    }

    // Actual-run ClassNotFoundException must not be misclassified as a preview restriction.
    JavaScriptTransform missingTransform = initializeTransform(
      "function transform(i, e, c) { i.stringField = String(Java.type('com.nonexistent.NoSuchClass')); e.emit(i); }",
      null, new MockTransformContext());
    ProgramFailureException thrown = Assert.assertThrows(
      ProgramFailureException.class, () -> missingTransform.transform(STRING_RECORD, new MockEmitter<>()));
    Assert.assertEquals(ErrorType.USER, thrown.getErrorType());
    Assert.assertTrue(thrown.getMessage().contains("Could not transform input:"));
    Assert.assertTrue(thrown.getMessage().contains("com.nonexistent.NoSuchClass"));
    Assert.assertFalse(thrown.getMessage().toLowerCase(Locale.ROOT).contains("not allowed during pipeline preview"));
  }

  private static JavaScriptTransform initializeTransform(String script, Schema outputSchema,
                                                         TransformContext context) throws Exception {
    JavaScriptTransform.Config config =
      new JavaScriptTransform.Config(script, outputSchema == null ? null : outputSchema.toString(), null);
    JavaScriptTransform transform = new JavaScriptTransform(config);
    transform.initialize(context);
    return transform;
  }

  private static MockEmitter<StructuredRecord> runTransform(String script, Schema outputSchema,
                                                            TransformContext context,
                                                            StructuredRecord input) throws Exception {
    JavaScriptTransform transform = initializeTransform(script, outputSchema, context);
    MockEmitter<StructuredRecord> emitter = new MockEmitter<>();
    transform.transform(input, emitter);
    return emitter;
  }

  private static void assertPreviewBlockedClass(String script, String expectedClassName) throws Exception {
    JavaScriptTransform transform = initializeTransform(script, null, new PreviewMockTransformContext());
    ProgramFailureException thrown = Assert.assertThrows(
      ProgramFailureException.class, () -> transform.transform(STRING_RECORD, new MockEmitter<>()));
    Assert.assertEquals(ErrorType.USER, thrown.getErrorType());
    String msg = thrown.getMessage();
    Assert.assertTrue("Expected message to name " + expectedClassName + ", got: " + msg,
                      msg.contains(expectedClassName));
    Assert.assertTrue("Expected preview restriction message for " + expectedClassName + ", got: " + msg,
                      msg.toLowerCase(Locale.ROOT).contains("not allowed during pipeline preview"));
  }

  private static void assertPreviewBlockedWithMessage(String script, String expectedSubstring) throws Exception {
    JavaScriptTransform transform = initializeTransform(script, null, new PreviewMockTransformContext());
    ProgramFailureException thrown = Assert.assertThrows(
      ProgramFailureException.class, () -> transform.transform(STRING_RECORD, new MockEmitter<>()));
    Assert.assertEquals(ErrorType.USER, thrown.getErrorType());
    String msg = thrown.getMessage();
    Assert.assertTrue("Expected failure message to contain '" + expectedSubstring + "', got: " + msg,
                      msg.contains(expectedSubstring));
    Assert.assertFalse("Expected direct JS failure rather than blocked-class message, got: " + msg,
                       msg.toLowerCase(Locale.ROOT).contains("not allowed during pipeline preview"));
  }

  private static void assertPreviewBlockedReflection(String script) throws Exception {
    JavaScriptTransform transform = initializeTransform(script, null, new PreviewMockTransformContext());
    ProgramFailureException thrown = Assert.assertThrows(
      ProgramFailureException.class, () -> transform.transform(STRING_RECORD, new MockEmitter<>()));
    Assert.assertEquals(ErrorType.USER, thrown.getErrorType());
    Assert.assertTrue("Expected ScriptException cause for reflection block, got: " + thrown.getCause(),
                      thrown.getCause() instanceof ScriptException);
    String lower = thrown.getMessage().toLowerCase(Locale.ROOT);
    Assert.assertTrue("Expected Nashorn reflection restriction message, got: " + thrown.getMessage(),
                      lower.contains("reflection") && lower.contains("class filter"));
  }

  private static void assertHasFailureForConfigProperty(ValidationException e, String propertyName) {
    boolean matched = e.getFailures().stream()
      .flatMap(f -> f.getCauses().stream())
      .anyMatch(c -> propertyName.equals(c.getAttribute(CauseAttributes.STAGE_CONFIG)));
    Assert.assertTrue("Expected validation failure on property '" + propertyName + "', got: " + e.getFailures(),
                      matched);
  }

  private static final class PreviewMockTransformContext extends MockTransformContext {
    PreviewMockTransformContext() {
    }

    PreviewMockTransformContext(String stageName, Map<String, String> arguments, LookupProvider lookupProvider) {
      super(stageName, arguments, lookupProvider);
    }

    public boolean isPreviewEnabled() {
      return true;
    }
  }

  private static final class NonPreviewMockTransformContext extends MockTransformContext {
    public boolean isPreviewEnabled() {
      return false;
    }
  }
}
