/*
 * Copyright the event-outboxer authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.bams22.outboxer.relay.stream;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;
import com.fasterxml.jackson.databind.node.TextNode;
import io.github.bams22.outboxer.spi.RelayAdmin.Filter;
import java.util.ArrayList;
import java.util.List;
import java.util.function.UnaryOperator;
import java.util.regex.Pattern;
import org.jspecify.annotations.Nullable;

/**
 * An exact scalar comparison against the inner wire JSON.
 *
 * @param path compiled traversal of JSON object keys and array indexes
 * @param expected exact scalar to match
 */
record RelayJsonFilter(UnaryOperator<JsonNode> path, JsonNode expected) {

    private static final ObjectReader JSON =
            new ObjectMapper()
                    .reader()
                    .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
                    .with(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);

    private static final String FIELD = "([^./\\[\\]*\\s]+)";
    private static final String INDEX = "\\[(0|[1-9][0-9]*)\\]";
    private static final Pattern FIRST = Pattern.compile(FIELD + "|" + INDEX);
    private static final Pattern NEXT = Pattern.compile("\\." + FIELD + "|" + INDEX);
    private static final Pattern INVALID_POINTER = Pattern.compile("~(?![01])|/\\*(?=/|$)");

    /**
     * Wire payload inspection outcome. Only unreadable bodies contribute to the skipped count.
     */
    enum Match {
        YES,
        NO,
        UNREADABLE
    }

    /**
     * Validate the input before reading candidates. A null result means no payload filter.
     */
    static @Nullable RelayJsonFilter compile(Filter filter) {
        String path = filter.path();
        if (path == null) {
            return null;
        }
        String value = java.util.Objects.requireNonNull(filter.value());
        return new RelayJsonFilter(compilePath(path), scalar(value, filter.jsonValue()));
    }

    /**
     * Parse the wire document only when requested. A missing node never matches JSON null.
     */
    Match match(@Nullable String wire) {
        if (wire == null) {
            return Match.UNREADABLE;
        }
        try {
            JsonNode document = JSON.readTree(wire);
            if (document.isMissingNode()) {
                return Match.UNREADABLE;
            }
            JsonNode actual = path.apply(document);
            boolean equal =
                    actual.isNumber() && expected.isNumber()
                            ? actual.decimalValue().compareTo(expected.decimalValue()) == 0
                            : actual.equals(expected);
            return equal ? Match.YES : Match.NO;
        } catch (JsonProcessingException e) {
            return Match.UNREADABLE;
        }
    }

    private static JsonNode scalar(String value, boolean jsonValue) {
        if (!jsonValue) {
            return TextNode.valueOf(value);
        }
        try {
            JsonNode node = JSON.readTree(value);
            if (node.isValueNode()) {
                return node;
            }
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Expected a JSON scalar value");
        }
        throw new IllegalArgumentException("Expected a JSON scalar value");
    }

    private static UnaryOperator<JsonNode> compilePath(String text) {
        if (text.startsWith("/")) {
            if (INVALID_POINTER.matcher(text).find()) {
                throw new IllegalArgumentException("Invalid JSON Pointer");
            }
            JsonPointer pointer = JsonPointer.compile(text);
            return node -> node.at(pointer);
        }

        List<UnaryOperator<JsonNode>> steps = new ArrayList<>();
        int offset = 0;
        while (offset < text.length()) {
            var matcher = (offset == 0 ? FIRST : NEXT).matcher(text).region(offset, text.length());
            if (!matcher.lookingAt()) {
                throw new IllegalArgumentException("Invalid JSON field path");
            }
            String field = matcher.group(1);
            if (field != null) {
                steps.add(node -> node.path(field));
            } else {
                int index;
                try {
                    index = Integer.parseInt(matcher.group(2));
                } catch (NumberFormatException e) {
                    throw new IllegalArgumentException("Invalid JSON array index");
                }
                steps.add(node -> node.path(index));
            }
            offset = matcher.end();
        }
        return node -> {
            for (var step : steps) {
                node = step.apply(node);
            }
            return node;
        };
    }
}
