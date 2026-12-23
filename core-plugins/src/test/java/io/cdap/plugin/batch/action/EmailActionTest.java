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

package io.cdap.plugin.batch.action;

import com.dumbster.smtp.SimpleSmtpServer;
import com.dumbster.smtp.SmtpMessage;
import io.cdap.cdap.common.utils.Networks;
import io.cdap.cdap.etl.api.batch.BatchActionContext;
import io.cdap.cdap.etl.api.validation.CauseAttributes;
import io.cdap.cdap.etl.api.validation.ValidationFailure;
import io.cdap.cdap.etl.mock.validation.MockFailureCollector;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.util.Iterator;
import java.util.List;

/**
 * Unit tests for {@link EmailAction}.
 */
public class EmailActionTest {

  @Test
  public void run_multipleRecipients_sendsSingleToHeader() throws Exception {
    int smtpPort = Networks.getRandomPort();
    SimpleSmtpServer smtpServer = SimpleSmtpServer.start(smtpPort);
    try {
      EmailAction.Config config = newConfig("from@test.com", "to1@test.com, to2@test.com", smtpPort);
      BatchActionContext context = Mockito.mock(BatchActionContext.class);
      Mockito.when(context.getFailureCollector()).thenReturn(new MockFailureCollector());
      EmailAction emailAction = new EmailAction(config);

      emailAction.run(context);

      Assert.assertEquals(1, smtpServer.getReceivedEmailSize());
      Iterator<?> emailIter = smtpServer.getReceivedEmail();
      SmtpMessage email = (SmtpMessage) emailIter.next();
      Assert.assertEquals("Test Subject", email.getHeaderValue("Subject"));
      String[] toHeaders = email.getHeaderValues("To");
      Assert.assertEquals(1, toHeaders.length);
      Assert.assertEquals("to1@test.com, to2@test.com", toHeaders[0]);
      Assert.assertFalse(emailIter.hasNext());
    } finally {
      smtpServer.stop();
    }
  }

  @Test
  public void run_defaultConfig_doesNotWriteSmtpDebugOutput() throws Exception {
    int smtpPort = Networks.getRandomPort();
    SimpleSmtpServer smtpServer = SimpleSmtpServer.start(smtpPort);
    PrintStream originalOut = System.out;
    ByteArrayOutputStream capturedOut = new ByteArrayOutputStream();
    try {
      EmailAction.Config config = newConfig("from@test.com", "to@test.com", smtpPort);
      BatchActionContext context = Mockito.mock(BatchActionContext.class);
      Mockito.when(context.getFailureCollector()).thenReturn(new MockFailureCollector());
      EmailAction emailAction = new EmailAction(config);
      System.setOut(new PrintStream(capturedOut, true, StandardCharsets.UTF_8.name()));

      emailAction.run(context);

      Assert.assertEquals(1, smtpServer.getReceivedEmailSize());
      String stdout = new String(capturedOut.toByteArray(), StandardCharsets.UTF_8);
      Assert.assertFalse("SMTP debug output should be disabled by default: " + stdout,
                         stdout.contains("DEBUG SMTP") || stdout.contains("MAIL FROM:"));
    } finally {
      System.setOut(originalOut);
      smtpServer.stop();
    }
  }

  @Test
  public void validate_nullSenderAndRecipients_recordsFailures() {
    EmailAction.Config config = new EmailAction.Config();
    MockFailureCollector collector = new MockFailureCollector();

    config.validate(collector);

    List<ValidationFailure> failures = collector.getValidationFailures();
    Assert.assertEquals(2, failures.size());
    Assert.assertEquals("sender",
                        failures.get(0).getCauses().get(0).getAttribute(CauseAttributes.STAGE_CONFIG));
    Assert.assertEquals("recipients",
                        failures.get(1).getCauses().get(0).getAttribute(CauseAttributes.STAGE_CONFIG));
  }

  @Test
  public void validate_blankSenderAndRecipients_recordsFailures() throws Exception {
    EmailAction.Config config = new EmailAction.Config();
    setField(config, "sender", "   ");
    setField(config, "recipients", "   ");
    MockFailureCollector collector = new MockFailureCollector();

    config.validate(collector);

    List<ValidationFailure> failures = collector.getValidationFailures();
    Assert.assertEquals(2, failures.size());
    Assert.assertEquals("sender",
                        failures.get(0).getCauses().get(0).getAttribute(CauseAttributes.STAGE_CONFIG));
    Assert.assertEquals("recipients",
                        failures.get(1).getCauses().get(0).getAttribute(CauseAttributes.STAGE_CONFIG));
  }

  @Test
  public void validate_commaOnlySenderAndRecipients_recordsFailures() throws Exception {
    EmailAction.Config config = new EmailAction.Config();
    setField(config, "sender", ",,,");
    setField(config, "recipients", ",,,");
    MockFailureCollector collector = new MockFailureCollector();

    config.validate(collector);

    List<ValidationFailure> failures = collector.getValidationFailures();
    Assert.assertEquals(2, failures.size());
    Assert.assertEquals("sender",
                        failures.get(0).getCauses().get(0).getAttribute(CauseAttributes.STAGE_CONFIG));
    Assert.assertEquals("recipients",
                        failures.get(1).getCauses().get(0).getAttribute(CauseAttributes.STAGE_CONFIG));
  }

  @Test
  public void validate_validSenderAndRecipients_succeeds() throws Exception {
    EmailAction.Config config = new EmailAction.Config();
    setField(config, "sender", "from@test.com");
    setField(config, "recipients", "to1@test.com, to2@test.com");
    MockFailureCollector collector = new MockFailureCollector();

    config.validate(collector);

    Assert.assertTrue(collector.getValidationFailures().isEmpty());
  }

  private static EmailAction.Config newConfig(String sender, String recipients, int port) throws Exception {
    EmailAction.Config config = new EmailAction.Config();
    setField(config, "sender", sender);
    setField(config, "recipients", recipients);
    setField(config, "subject", "Test Subject");
    setField(config, "message", "Test message body.");
    setField(config, "port", port);
    return config;
  }

  private static void setField(Object target, String fieldName, Object value) throws Exception {
    Field field = target.getClass().getDeclaredField(fieldName);
    field.setAccessible(true);
    field.set(target, value);
  }
}
