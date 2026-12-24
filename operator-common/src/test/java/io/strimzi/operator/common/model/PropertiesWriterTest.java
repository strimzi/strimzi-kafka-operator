/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.operator.common.model;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.StringReader;
import java.util.Properties;

import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.CoreMatchers.nullValue;
import static org.hamcrest.MatcherAssert.assertThat;

public class PropertiesWriterTest {
    private static final String NL = System.lineSeparator();

    private static Properties load(String properties) throws IOException {
        Properties props = new Properties();
        props.load(new StringReader(properties));
        return props;
    }

    @Test
    public void testOption() {
        String config = new PropertiesWriter()
                .option("key", "value")
                .option("number", 1)
                .option("boolean", true)
                .option("null", null)
                .toString();

        assertThat(config, is("key=value" + NL + "number=1" + NL + "boolean=true" + NL + "null=null" + NL));
    }

    @Test
    public void testOptionEscaping() throws IOException {
        String config = new PropertiesWriter()
                .option("client.id\rsecurity.protocol", "SSL")
                .option("client.id\nsecurity.protocol", "SSL")
                .option("#comment", "value")
                .option("!comment", "value")
                .option("not#comment", "value")
                .option("key with:special=chars", "value")
                .option("client.id", "my-client\nsecurity.protocol=PLAINTEXT")
                .option("value", " leading\\backslash\r\n")
                .toString();

        Properties parsed = load(config);
        assertThat(parsed.size(), is(8));
        assertThat(parsed.getProperty("client.id\rsecurity.protocol"), is("SSL"));
        assertThat(parsed.getProperty("client.id\nsecurity.protocol"), is("SSL"));
        assertThat(parsed.getProperty("#comment"), is("value"));
        assertThat(parsed.getProperty("!comment"), is("value"));
        assertThat(parsed.getProperty("not#comment"), is("value"));
        assertThat(parsed.getProperty("key with:special=chars"), is("value"));
        assertThat(parsed.getProperty("client.id"), is("my-client\nsecurity.protocol=PLAINTEXT"));
        assertThat(parsed.getProperty("value"), is(" leading\\backslash\r\n"));
        assertThat(parsed.getProperty("security.protocol"), is(nullValue()));

        // Our own reader parses the output the same way as java.util.Properties
        assertThat(new OrderedProperties().addStringPairs(config).asMap(), is(parsed));
    }

    @Test
    public void testOptions() throws IOException {
        OrderedProperties options = new OrderedProperties()
                .addPair("client.id\rsecurity.protocol", "SSL")
                .addPair("client.id", "my-client\nsecurity.protocol=PLAINTEXT")
                .addPair("acks", " all");

        String config = new PropertiesWriter()
                .options(options)
                .options("producer.", options)
                .toString();

        Properties parsed = load(config);
        assertThat(parsed.size(), is(6));
        assertThat(parsed.getProperty("acks"), is(" all"));
        assertThat(parsed.getProperty("producer.client.id\rsecurity.protocol"), is("SSL"));
        assertThat(parsed.getProperty("producer.client.id"), is("my-client\nsecurity.protocol=PLAINTEXT"));
        assertThat(parsed.getProperty("producer.acks"), is(" all"));
        assertThat(parsed.getProperty("security.protocol"), is(nullValue()));

        assertThat(new PropertiesWriter().options(options).toString(), is(options.asPairs()));
    }

    @Test
    public void testCommentsAndHeaders() throws IOException {
        String config = new PropertiesWriter()
                .fileHeader("First line", "Second line")
                .sectionHeader("My section")
                .comment("My comment\nsecurity.protocol=PLAINTEXT")
                .option("key", "value")
                .emptyLine()
                .toString();

        assertThat(config, is("##############################" + NL
                + "##############################" + NL
                + "# First line" + NL
                + "# Second line" + NL
                + "##############################" + NL
                + "##############################" + NL
                + NL
                + "##########" + NL
                + "# My section" + NL
                + "##########" + NL
                + "# My comment" + NL
                + "# security.protocol=PLAINTEXT" + NL
                + "key=value" + NL
                + NL));

        // New lines in comments cannot inject options
        Properties parsed = load(config);
        assertThat(parsed.size(), is(1));
        assertThat(parsed.getProperty("key"), is("value"));
    }
}
