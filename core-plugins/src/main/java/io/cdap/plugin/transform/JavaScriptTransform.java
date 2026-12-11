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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonSyntaxException;
import io.cdap.cdap.api.annotation.Description;
import io.cdap.cdap.api.annotation.Name;
import io.cdap.cdap.api.annotation.Plugin;
import io.cdap.cdap.api.data.format.StructuredRecord;
import io.cdap.cdap.api.data.schema.Schema;
import io.cdap.cdap.api.exception.ErrorCategory;
import io.cdap.cdap.api.exception.ErrorType;
import io.cdap.cdap.api.exception.ErrorUtils;
import io.cdap.cdap.api.plugin.PluginConfig;
import io.cdap.cdap.etl.api.Arguments;
import io.cdap.cdap.etl.api.Emitter;
import io.cdap.cdap.etl.api.FailureCollector;
import io.cdap.cdap.etl.api.InvalidEntry;
import io.cdap.cdap.etl.api.LookupConfig;
import io.cdap.cdap.etl.api.PipelineConfigurer;
import io.cdap.cdap.etl.api.StageMetrics;
import io.cdap.cdap.etl.api.StageSubmitterContext;
import io.cdap.cdap.etl.api.Transform;
import io.cdap.cdap.etl.api.TransformContext;
import io.cdap.cdap.etl.api.lineage.field.FieldOperation;
import io.cdap.cdap.etl.api.lineage.field.FieldTransformOperation;
import io.cdap.cdap.format.StructuredRecordStringConverter;
import io.cdap.plugin.ScriptConstants;
import io.cdap.plugin.common.SchemaValidator;
import io.cdap.plugin.common.StructuredRecordSerializer;
import io.cdap.plugin.common.script.JavaTypeConverters;
import io.cdap.plugin.common.script.ScriptContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import javax.script.Compilable;
import javax.script.Invocable;
import javax.script.ScriptEngine;
import javax.script.ScriptEngineManager;
import javax.script.ScriptException;

/**
 * Transforms records using custom JavaScript provided by the config.
 */
@Plugin(type = "transform")
@Name("JavaScript")
@Description("Executes user-provided JavaScript that transforms one record into zero or more records.")
public class JavaScriptTransform extends Transform<StructuredRecord, StructuredRecord> {
  private static final Gson GSON = new GsonBuilder()
    .registerTypeAdapter(StructuredRecord.class, new StructuredRecordSerializer())
    .create();
  private static final Logger LOG = LoggerFactory.getLogger(JavaScriptTransform.class);
  private static final String FUNCTION_NAME = "dont_name_your_function_this";
  private static final String VARIABLE_NAME = "dont_name_your_variable_this";
  private static final String EMITTER_NAME = "dont_name_your_variable2_this";
  private static final String CONTEXT_NAME = "dont_name_your_context_this";
  private ScriptEngine engine;
  private Invocable invocable;
  private Schema schema;
  private Schema errSchema;
  private final Config config;
  private StageMetrics metrics;
  private boolean previewMode;

  @Nullable
  private Method somValuesMethod;

  /**
   * Configuration for the script transform.
   */
  public static class Config extends PluginConfig {
    private static final String LOOKUP = "lookup";
    private static final String SCHEMA = "schema";
    private static final String SCRIPT = "script";

    @Description("JavaScript defining how to transform input record into zero or more records. " +
      "The script must implement a function " +
      "called 'transform', which takes as input a JSON object (representing the input record) " +
      "emitter object, which can be used to emit records and error messages" +
      "and a context object (which contains CDAP metrics, logger and lookup)" +
      "For example:\n" +
      "'function transform(input, emitter, context) {\n" +
      "  if(context.getLookup('blacklist').lookup(input.id) != null) {\n" +
      "     emitter.emitError({\"errorCode\":31, \"errorMsg\":\"blacklisted id\", \"invalidRecord\": input}); \n" +
      "  } else {\n" +
      "     if(input.count < 0) {\n" +
      "       context.getMetrics().count(\"negative.count\", 1);\n" +
      "       context.getLogger().debug(\"Received record with negative count\");\n" +
      "     }\n" +
      "  input.count = input.count * 1024;\n" +
      "  emitter.emit(input); " +
      "  } \n" +
      "}'\n" +
      "will emit an error if the input id is present in blacklist table, else scale the 'count' field by 1024"
    )
    private final String script;

    @Description("The schema of output objects. If no schema is given, it is assumed that the output schema is " +
      "the same as the input schema.")
    @Nullable
    private final String schema;

    @Description("Lookup tables to use during transform. Currently supports KeyValueTable.")
    @Nullable
    private final String lookup;

    public Config(String script, String schema, LookupConfig lookup) {
      this.script = script;
      this.schema = schema;
      this.lookup = GSON.toJson(lookup);
    }
  }

  // for unit tests, otherwise config is injected by plugin framework.
  public JavaScriptTransform(Config config) {
    this.config = config;
  }

  @Override
  public void configurePipeline(PipelineConfigurer pipelineConfigurer) throws IllegalArgumentException {
    super.configurePipeline(pipelineConfigurer);
    FailureCollector collector = pipelineConfigurer.getStageConfigurer().getFailureCollector();
    parseLookupConfig(collector);
    validateScriptSyntax(collector);
    Schema parsedSchema = parseOutputSchema(collector);
    collector.getOrThrowException();

    Schema outputSchema = parsedSchema == null
      ? pipelineConfigurer.getStageConfigurer().getInputSchema()
      : parsedSchema;
    pipelineConfigurer.getStageConfigurer().setOutputSchema(outputSchema);
    // TODO: CDAP-4169 verify existence of configured lookup tables
  }

  @Override
  public void prepareRun(StageSubmitterContext context) throws Exception {
    super.prepareRun(context);
    List<String> inputFields = new ArrayList<>();
    List<String> outputFields = new ArrayList<>();
    Schema inputSchema = context.getInputSchema();
    if (SchemaValidator.canRecordLineage(inputSchema, "input")) {
      //noinspection ConstantConditions
      inputFields = inputSchema.getFields().stream().map(Schema.Field::getName).collect(Collectors.toList());
    }
    Schema outputSchema = context.getOutputSchema();
    if (SchemaValidator.canRecordLineage(outputSchema, "output")) {
      //noinspection ConstantConditions
      outputFields = outputSchema.getFields().stream().map(Schema.Field::getName).collect(Collectors.toList());
    }
    FieldOperation dataPrepOperation = new FieldTransformOperation("JavaScript", config.script, inputFields,
                                                                   outputFields);
    context.record(Collections.singletonList(dataPrepOperation));
  }

  @Override
  public void initialize(TransformContext context) throws Exception {
    super.initialize(context);
    metrics = context.getMetrics();
    setErrorSchema(context.getInputSchema());

    // for Nashorn (Java 8+) support -- get method to convert ScriptObjectMirror to List
    try {
      Class<?> somClass = Class.forName("jdk.nashorn.api.scripting.ScriptObjectMirror");
      somValuesMethod = somClass.getMethod("values");
    } catch (NoSuchMethodException e) {
      String error = "Failed to get method ScriptObjectMirror#values() for converting ScriptObjectMirror to List." +
        " Please check your version of Nashorn is supported.";
      throw ErrorUtils.getProgramFailureException(new ErrorCategory(ErrorCategory.ErrorCategoryEnum.PLUGIN),
                                                  error, error, ErrorType.SYSTEM, false, e);
    } catch (ClassNotFoundException e) {
      // Ignore -- we don't have Nashorn, so no need to handle Nashorn
    }

    init(context, context.getFailureCollector());
  }

  @VisibleForTesting
  void setErrorSchema(Schema schema) {
    errSchema = schema;
  }

  @Override
  public void transform(StructuredRecord input, Emitter<StructuredRecord> emitter) {
    try {
      engine.eval(String.format("var %s = %s;", VARIABLE_NAME, StructuredRecordStringConverter.toJsonString(input)));
      Emitter<Map> jsEmitter = new JSEmitter(emitter, schema == null ? input.getSchema() : schema);
      engine.put(EMITTER_NAME, jsEmitter);
      invocable.invokeFunction(FUNCTION_NAME);
    } catch (Exception e) {
      String blockedClassError = previewMode ? JavaScriptPreviewSandbox.blockedClassError(e) : null;
      String error = blockedClassError != null
          ? blockedClassError
          : String.format("Could not transform input: %s", e.getMessage());
      throw ErrorUtils.getProgramFailureException(new ErrorCategory(ErrorCategory.ErrorCategoryEnum.PLUGIN),
                                                  error, error, ErrorType.USER, false, e);
    }
  }

  /**
   * Emitter to be used from within JavaScript code
   */
  public final class JSEmitter implements Emitter<Map> {

    private final Emitter<StructuredRecord> emitter;
    private final Schema schema;

    public JSEmitter(Emitter<StructuredRecord> emitter, Schema schema) {
      this.emitter = emitter;
      this.schema = schema;
    }

    @Override
    public void emit(Map value) {
      emitter.emit(decodeRecord(value, schema));
    }

    @Override
    public void emitAlert(Map<String, String> payload) {
      emitter.emitAlert(payload);
    }

    @Override
    public void emitError(InvalidEntry<Map> invalidEntry) {
      emitter.emitError(new InvalidEntry<>(invalidEntry.getErrorCode(), invalidEntry.getErrorMsg(),
                                           decodeRecord(invalidEntry.getInvalidRecord(), errSchema)));
    }

    public void emitError(Map invalidEntry) {
      emitter.emitError(
        getErrorObject(invalidEntry, decodeRecord((Map) invalidEntry.get("invalidRecord"), errSchema)));
    }
  }

  private InvalidEntry<StructuredRecord> getErrorObject(Map result, StructuredRecord input) {
    Preconditions.checkState(result.containsKey("errorCode"));

    Object errorCode = result.get("errorCode");
    Preconditions.checkState(errorCode instanceof Number,
                             "errorCode entry in resultMap is not a valid number. " +
                               "please check your script to make sure error-code is a number");
    int errorCodeInt;
    // since javascript number's are 64-bit they get converted to Double in java,
    // so we have to get integer value of the double for creating invalid entry errorCode.
    if (errorCode instanceof Integer) {
      errorCodeInt = (Integer) errorCode;
    } else if (errorCode instanceof Double) {
      Double errorCodeDouble = ((Double) errorCode);
      Preconditions.checkState((errorCodeDouble >= Integer.MIN_VALUE && errorCodeDouble <= Integer.MAX_VALUE),
                               "errorCode must be a valid Integer");
      errorCodeInt = errorCodeDouble.intValue();
    } else {
      String error = String.format("Unsupported errorCode type: %s", errorCode.getClass().getName());
      throw ErrorUtils.getProgramFailureException(new ErrorCategory(ErrorCategory.ErrorCategoryEnum.PLUGIN),
                                                  error, error, ErrorType.USER, false, null);
    }
    return new InvalidEntry<>(errorCodeInt, (String) result.get("errorMsg"), input);
  }

  private Object decode(Object object, Schema schema) {
    Schema.Type type = schema.getType();

    Schema.LogicalType logicalType = schema.getLogicalType();
    if (logicalType != null) {
      switch (logicalType) {
        case DECIMAL:
          BigDecimal bigDecimal = null;
          if (object instanceof Number) {
            double doubleValue = ((Number) object).doubleValue();
            bigDecimal = BigDecimal.valueOf(doubleValue).setScale(schema.getScale(), RoundingMode.HALF_EVEN);
          }
          if (bigDecimal != null) {
            return bigDecimal.unscaledValue().toByteArray();
          }
      }
    }

    switch (type) {
      case NULL:
      case BOOLEAN:
      case INT:
      case LONG:
      case FLOAT:
      case DOUBLE:
      case BYTES:
      case STRING:
        return decodeSimpleType(object, schema);
      case ENUM:
        break;
      case ARRAY:
        return decodeArray(jsObject2List(object), schema.getComponentSchema());
      case MAP:
        Schema keySchema = schema.getMapSchema().getKey();
        Schema valSchema = schema.getMapSchema().getValue();
        // Should be fine to cast since schema tells us what it is.
        //noinspection unchecked
        return decodeMap((Map<Object, Object>) object, keySchema, valSchema);
      case RECORD:
        return decodeRecord((Map) object, schema);
      case UNION:
        return decodeUnion(object, schema.getUnionSchemas());
    }
    String error = String.format("Unable decode object with schema %s", schema);
    throw ErrorUtils.getProgramFailureException(new ErrorCategory(ErrorCategory.ErrorCategoryEnum.PLUGIN),
                                                error, error, ErrorType.USER, false, null);
  }

  private StructuredRecord decodeRecord(Map nativeObject, Schema schema) {
    StructuredRecord.Builder builder = StructuredRecord.builder(schema);
    for (Schema.Field field : schema.getFields()) {
      String fieldName = field.getName();
      Object fieldVal = nativeObject.get(fieldName);
      builder.set(fieldName, decode(fieldVal, field.getSchema()));
    }
    return builder.build();
  }

  private List jsObject2List(Object object) {
    if (somValuesMethod != null) {
      // using Nashorn (Java 8+) -- convert ScriptObjectMirror to List
      try {
        return (List) somValuesMethod.invoke(object);
      } catch (InvocationTargetException | IllegalAccessException | ClassCastException e) {
        String error = "Failed to convert ScriptObjectMirror to List";
        throw ErrorUtils.getProgramFailureException(new ErrorCategory(ErrorCategory.ErrorCategoryEnum.PLUGIN),
                                                    error, error, ErrorType.USER, false, null);
      }
    }
    return (List) object;
  }

  @SuppressWarnings("RedundantCast")
  private Object decodeSimpleType(Object object, Schema schema) {
    Schema.Type type = schema.getType();
    switch (type) {
      case NULL:
        return null;
      // numbers come back as Numbers
      case INT:
        return ((Number) object).intValue();
      case LONG:
        return ((Number) object).longValue();
      case FLOAT:
        return ((Number) object).floatValue();
      case BYTES:
        List byteArr = jsObject2List(object);
        byte[] output = new byte[byteArr.size()];
        for (int i = 0; i < output.length; i++) {
          // everything is a number
          output[i] = ((Number) byteArr.get(i)).byteValue();
        }
        return output;
      case DOUBLE:
        // case so that if it's not really a double it will fail. This is possible for unions,
        // where we don't know what the actual type of the object should be.
        return ((Number) object).doubleValue();
      case BOOLEAN:
        return (Boolean) object;
      case STRING:
        return (String) object;
    }
    String error = String.format("Unable decode object with schema %s", schema);
    throw ErrorUtils.getProgramFailureException(new ErrorCategory(ErrorCategory.ErrorCategoryEnum.PLUGIN),
                                                error, error, ErrorType.USER, false, null);
  }

  private Map<Object, Object> decodeMap(Map<Object, Object> object, Schema keySchema, Schema valSchema) {
    Map<Object, Object> output = Maps.newHashMap();
    for (Map.Entry<Object, Object> entry : object.entrySet()) {
      output.put(decode(entry.getKey(), keySchema), decode(entry.getValue(), valSchema));
    }
    return output;
  }

  private List<Object> decodeArray(List nativeArray, Schema componentSchema) {
    List<Object> arr = Lists.newArrayListWithCapacity(nativeArray.size());
    for (Object arrObj : nativeArray) {
      arr.add(decode(arrObj, componentSchema));
    }
    return arr;
  }

  private Object decodeUnion(Object object, List<Schema> schemas) {
    for (Schema schema : schemas) {
      try {
        return decode(object, schema);
      } catch (Exception e) {
        // could be ok, just move on and try the next schema
      }
    }
    String error = String.format("Unable decode union with schema %s", schema);
    throw ErrorUtils.getProgramFailureException(new ErrorCategory(ErrorCategory.ErrorCategoryEnum.PLUGIN),
                                                error, error, ErrorType.USER, false, null);
  }

  private void validateScriptSyntax(FailureCollector collector) {
    ScriptEngine syntaxEngine = JavaScriptPreviewSandbox.createEngine(getClass().getClassLoader());
    if (!(syntaxEngine instanceof Compilable)) {
      collector.addFailure("JavaScript engine does not support syntax-only compilation.", null)
        .withConfigProperty(Config.SCRIPT);
      return;
    }
    try {
      ((Compilable) syntaxEngine).compile(wrapScript());
    } catch (ScriptException e) {
      collector.addFailure(String.format("Invalid script: %s.", e.getMessage()), null)
        .withConfigProperty(Config.SCRIPT);
    }
  }

  private String wrapScript() {
    // Wrap the user script so we can pass the 'input' json into the transform function.
    // That is, we want people to implement function transform(input) { ... }
    // rather than function transform() { ... } and have them access a global variable.
    return String.format("function %s() { return transform(%s, %s, %s); }\n%s",
                         FUNCTION_NAME, VARIABLE_NAME, EMITTER_NAME, CONTEXT_NAME, config.script);
  }

  @Nullable
  private LookupConfig parseLookupConfig(FailureCollector collector) {
    try {
      return GSON.fromJson(config.lookup, LookupConfig.class);
    } catch (JsonSyntaxException e) {
      collector.addFailure("Invalid lookup config.", "Expected JSON map of string to string.")
        .withConfigProperty(Config.LOOKUP);
      return null;
    }
  }

  @Nullable
  private Schema parseOutputSchema(FailureCollector collector) {
    if (config.schema == null) {
      return null;
    }
    try {
      return Schema.parseJson(config.schema);
    } catch (IOException e) {
      collector.addFailure(String.format("Invalid schema: %s.", e.getMessage()),
                           "Output schema must be JSON parseable.")
        .withConfigProperty(Config.SCHEMA);
      return null;
    }
  }

  private void init(TransformContext context, FailureCollector collector) {
    previewMode = JavaScriptPreviewSandbox.isPreviewRun(context);
    if (previewMode) {
      engine = JavaScriptPreviewSandbox.createEngine(getClass().getClassLoader());
    } else {
      ScriptEngineManager manager = new ScriptEngineManager(getClass().getClassLoader());
      engine = manager.getEngineByName("JavaScript");
    }
    try {
      engine.eval(ScriptConstants.HELPER_DEFINITION);
    } catch (ScriptException e) {
      // shouldn't happen
      collector.addFailure("Failed to define helper functions.", null);
      throw collector.getOrThrowException();
    }

    JavaTypeConverters js = ((Invocable) engine).getInterface(
      engine.get(ScriptConstants.HELPER_NAME), JavaTypeConverters.class);

    LookupConfig lookupConfig = parseLookupConfig(collector);
    collector.getOrThrowException();

    Logger scriptLogger = previewMode ? JavaScriptPreviewSandbox.wrapLogger(LOG) : LOG;
    Arguments rawArguments = context.getArguments();
    Arguments scriptArguments = (previewMode && rawArguments != null)
      ? JavaScriptPreviewSandbox.wrapArguments(rawArguments)
      : rawArguments;
    engine.put(CONTEXT_NAME, new ScriptContext(scriptLogger, metrics, context, lookupConfig, js, scriptArguments));

    try {
      // this is pretty ugly, but doing this so that we can pass the 'input' json into the transform function.
      // that is, we want people to implement
      // function transform(input) { ... }
      // rather than function transform() { ... } and have them access a global variable in the function
      engine.eval(wrapScript());
    } catch (ScriptException e) {
      String blockedClassError = previewMode ? JavaScriptPreviewSandbox.blockedClassError(e) : null;
      String errorMessage = blockedClassError != null ? blockedClassError
          : String.format("Invalid script: %s.", e.getMessage());
      collector.addFailure(errorMessage, null).withConfigProperty(Config.SCRIPT);
    } catch (RuntimeException e) {
      String blockedClassError = previewMode ? JavaScriptPreviewSandbox.blockedClassError(e) : null;
      if (blockedClassError == null) {
        throw e;
      }
      collector.addFailure(blockedClassError, null).withConfigProperty(Config.SCRIPT);
    }
    invocable = (Invocable) engine;
    schema = parseOutputSchema(collector);
    collector.getOrThrowException();
  }
}
