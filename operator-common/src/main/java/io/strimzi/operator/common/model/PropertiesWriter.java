/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.operator.common.model;

import java.util.Map;
import java.util.regex.Pattern;

/**
 * Writer for generating configuration files in the Java Properties format. It is used to generate all the properties
 * files created by Strimzi (such as the Kafka broker, Connect, or Bridge configurations). All configuration options
 * should be written through this class to make sure their keys and values are properly escaped. That makes sure that
 * keys and values containing special characters (such as new lines) cannot inject additional options into the
 * configuration file.
 *
 * Each option is written on a separate line as key=value:
 *   - Any '=', ':', ' ', '\t', '\f', '\\', '\r', or '\n' in the key will be escaped.
 *   - Any leading '#' or '!' in the key will be escaped (they would otherwise turn the line into a comment).
 *   - Any '\\', '\r', or '\n' in the value will be escaped.
 *   - Any leading ' ', '\t', or '\f' in the value will be escaped.
 *
 * Comments are written as one or more lines starting with '# '. Any new lines in the comment are used to split it into
 * multiple comment lines.
 *
 * An instance of this class is not thread-safe.
 */
public class PropertiesWriter {
    private static final Pattern LINE_SPLITTER = Pattern.compile("[\\r\\n]+");
    private static final String FILE_HEADER_SEPARATOR = "##############################";
    private static final String SECTION_HEADER_SEPARATOR = "##########";

    private final StringBuilder sb = new StringBuilder();

    /**
     * Constructor
     */
    public PropertiesWriter() { }

    /**
     * Writes a configuration option. The key and the value are escaped.
     *
     * @param key   The key of the option
     * @param value The value of the option. It is converted to a String using String.valueOf(...).
     *
     * @return  This instance for chaining
     */
    public PropertiesWriter option(String key, Object value) {
        escapeKey(key);
        sb.append('=');
        escapeValue(String.valueOf(value));
        newLine();
        return this;
    }

    /**
     * Writes all the configuration options from the OrderedProperties instance.
     *
     * @param options   Options that should be written
     *
     * @return  This instance for chaining
     */
    public PropertiesWriter options(OrderedProperties options) {
        return options("", options);
    }

    /**
     * Writes all the configuration options from the OrderedProperties instance with a prefix prepended to every key
     * (e.g. {@code producer.}).
     *
     * @param keyPrefix The prefix which should be prepended to every key
     * @param options   Options that should be written
     *
     * @return  This instance for chaining
     */
    public PropertiesWriter options(String keyPrefix, OrderedProperties options) {
        for (Map.Entry<String, String> entry : options.asMap().entrySet()) {
            option(keyPrefix + entry.getKey(), entry.getValue());
        }

        return this;
    }

    /**
     * Writes a comment. Any new lines in the comment are used to split it into multiple comment lines.
     *
     * @param comment   The comment
     *
     * @return  This instance for chaining
     */
    public PropertiesWriter comment(String comment) {
        for (String line : LINE_SPLITTER.split(comment)) {
            sb.append("# ").append(line);
            newLine();
        }

        return this;
    }

    /**
     * Writes a section header. This makes the configuration file more human-readable when looking for issues in
     * running pods etc.
     *
     * @param sectionName   Name of the section
     *
     * @return  This instance for chaining
     */
    public PropertiesWriter sectionHeader(String sectionName) {
        separator(SECTION_HEADER_SEPARATOR);
        comment(sectionName);
        separator(SECTION_HEADER_SEPARATOR);
        return this;
    }

    /**
     * Writes a file header which is used at the beginning of the configuration file.
     *
     * @param lines Lines of the file header
     *
     * @return  This instance for chaining
     */
    public PropertiesWriter fileHeader(String... lines) {
        separator(FILE_HEADER_SEPARATOR);
        separator(FILE_HEADER_SEPARATOR);
        for (String line : lines) {
            comment(line);
        }
        separator(FILE_HEADER_SEPARATOR);
        separator(FILE_HEADER_SEPARATOR);
        emptyLine();
        return this;
    }

    /**
     * Writes an empty line.
     *
     * @return  This instance for chaining
     */
    public PropertiesWriter emptyLine() {
        newLine();
        return this;
    }

    /**
     * Returns the generated properties file
     *
     * @return  The properties file as a String
     */
    @Override
    public String toString() {
        return sb.toString();
    }

    private void separator(String separator) {
        sb.append(separator);
        newLine();
    }

    private void newLine() {
        sb.append(System.lineSeparator());
    }

    /**
     * A properties key may not contain '=', ':', ' ', '\t', '\f', '\r' or '\n' and may not start with '#' or '!'.
     * Escape the key.
     *
     * @param k     The key
     */
    private void escapeKey(String k) {
        for (int i = 0; i < k.length(); ++i) {
            char c = k.charAt(i);
            switch (c) {
                case '\r':
                    sb.append("\\r");
                    continue;
                case '\n':
                    sb.append("\\n");
                    continue;
                case '#':
                case '!':
                    // Key starting with # or ! would be considered a comment
                    if (i == 0) {
                        sb.append('\\');
                    }
                    break;
                case '=':
                case ':':
                case ' ':
                case '\t':
                case '\f':
                case '\\':
                    sb.append('\\');
                    break;
                default:
                    break;
            }
            sb.append(c);
        }
    }

    /**
     * A properties value may not contain '\r', '\n'. Value may not have leading white space.
     * Escape the value.
     *
     * @param v     The value
     */
    private void escapeValue(String v) {
        for (int i = 0; i < v.length(); ++i) {
            char c = v.charAt(i);
            switch (c) {
                case '\r':
                    sb.append("\\r");
                    break;
                case '\n':
                    sb.append("\\n");
                    break;
                case '\\':
                    sb.append("\\\\");
                    break;
                case ' ':
                case '\t':
                case '\f':
                    // Value may not have leading white space.
                    if (i == 0) {
                        sb.append('\\');
                    }
                    sb.append(c);
                    break;
                default:
                    sb.append(c);
                    break;
            }
        }
    }
}
