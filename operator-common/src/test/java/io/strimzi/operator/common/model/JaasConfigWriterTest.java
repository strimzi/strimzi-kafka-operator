/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.operator.common.model;

import org.junit.jupiter.api.Test;

import javax.security.auth.login.AppConfigurationEntry;
import javax.security.auth.login.Configuration;

import java.lang.reflect.Constructor;
import java.util.List;
import java.util.Map;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class JaasConfigWriterTest {
    @Test
    public void testJaasConfig() {
        String jaasConfig = new JaasConfigWriter("org.apache.kafka.common.security.scram.ScramLoginModule")
                .option("username", "my-user")
                .option("password", "${strimzisecrets:my-namespace/my-secret:password}")
                .option("oauth.expiration.seconds", 3600)
                .toString();

        assertThat(jaasConfig, is("org.apache.kafka.common.security.scram.ScramLoginModule required username=\"my-user\" password=\"${strimzisecrets:my-namespace/my-secret:password}\" oauth.expiration.seconds=\"3600\";"));

        AppConfigurationEntry entry = parseJaasConfig(jaasConfig);
        assertThat(entry.getLoginModuleName(), is("org.apache.kafka.common.security.scram.ScramLoginModule"));
        assertThat(entry.getControlFlag(), is(AppConfigurationEntry.LoginModuleControlFlag.REQUIRED));
        assertThat(entry.getOptions(), is(Map.of("username", "my-user", "password", "${strimzisecrets:my-namespace/my-secret:password}", "oauth.expiration.seconds", "3600")));
    }

    @Test
    public void testJaasConfigWithoutOptions() {
        String jaasConfig = new JaasConfigWriter("org.apache.kafka.common.security.scram.ScramLoginModule").toString();

        assertThat(jaasConfig, is("org.apache.kafka.common.security.scram.ScramLoginModule required ;"));
        assertThat(parseJaasConfig(jaasConfig).getOptions(), is(Map.of()));
    }

    @Test
    public void testValuesAreEscaped() {
        for (String value : List.of("my\"user", "my-user\" password=\"injected", "my-user\";OtherModule required option=\"", "my\\user", "my-user\\", "my\nuser", "my\r\nuser", "my 'user' ${and} ;=")) {
            String jaasConfig = new JaasConfigWriter("org.apache.kafka.common.security.plain.PlainLoginModule")
                    .option("username", value)
                    .option("password", "my-password")
                    .toString();

            AppConfigurationEntry entry = parseJaasConfig(jaasConfig);
            assertThat(entry.getLoginModuleName(), is("org.apache.kafka.common.security.plain.PlainLoginModule"));
            assertThat(entry.getOptions(), is(Map.of("username", value, "password", "my-password")));
        }
    }

    @Test
    public void testInvalidNames() {
        assertThrows(IllegalArgumentException.class, () -> new JaasConfigWriter(""));
        assertThrows(IllegalArgumentException.class, () -> new JaasConfigWriter("org.example.Module required;"));
        assertThrows(IllegalArgumentException.class, () -> new JaasConfigWriter("org.example.Module=x"));
        assertThrows(NullPointerException.class, () -> new JaasConfigWriter(null));
        assertThrows(IllegalArgumentException.class, () -> new JaasConfigWriter("1org.example.Module"));

        JaasConfigWriter writer = new JaasConfigWriter("org.example.Module");
        assertThrows(IllegalArgumentException.class, () -> writer.option("", "value"));
        assertThrows(IllegalArgumentException.class, () -> writer.option("key=\"value\" other", "value"));
        assertThrows(IllegalArgumentException.class, () -> writer.option("key;", "value"));
        assertThrows(IllegalArgumentException.class, () -> writer.option("1key", "value"));
        assertThrows(IllegalArgumentException.class, () -> writer.option(".key", "value"));
        assertThrows(IllegalArgumentException.class, () -> writer.option("-key", "value"));
        assertThrows(NullPointerException.class, () -> writer.option(null, "value"));
        assertThrows(NullPointerException.class, () -> writer.option("key", null));
    }

    @Test
    public void testValidNames() {
        String jaasConfig = new JaasConfigWriter("org.example.Module")
                .option("_key", "value1")
                .option("$key", "value2")
                .option("key-1.x_y$", "value3")
                .toString();

        AppConfigurationEntry entry = parseJaasConfig(jaasConfig);
        assertThat(entry.getLoginModuleName(), is("org.example.Module"));
        assertThat(entry.getOptions(), is(Map.of("_key", "value1", "$key", "value2", "key-1.x_y$", "value3")));
    }

    /**
     * Parses a JAAS configuration using the same code as used by Kafka.
     *
     * @param jaasConfig    The JAAS configuration
     *
     * @return  The parsed configuration entry
     */
    public static AppConfigurationEntry parseJaasConfig(String jaasConfig) {
        // The org.apache.kafka.common.security.JaasConfig class is package-private, so we use reflection
        try {
            Class<?> aClass = Class.forName("org.apache.kafka.common.security.JaasConfig");
            Constructor<?> declaredConstructor = aClass.getDeclaredConstructor(String.class, String.class);
            declaredConstructor.setAccessible(true);
            Configuration configuration = (Configuration) declaredConstructor.newInstance("Foo", jaasConfig);
            AppConfigurationEntry[] entries = configuration.getAppConfigurationEntry("Foo");
            assertThat(entries.length, is(1));
            return entries[0];
        } catch (ReflectiveOperationException e) {
            throw new RuntimeException(e);
        }
    }
}
