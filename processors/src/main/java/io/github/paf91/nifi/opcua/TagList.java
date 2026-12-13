/* SPDX-License-Identifier: Apache-2.0 */
package io.github.paf91.nifi.opcua;

import com.fasterxml.jackson.core.JsonLocation;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;

import java.util.*;
import java.util.regex.Pattern;

/** Shared parser for configuration validation and subscription creation. */
final class TagList {
    private static final Pattern LINE_BREAK = Pattern.compile("\\r\\n|\\n|\\r");
    private static final Pattern NODE_ID = Pattern.compile("^(?:ns=[0-9]+;)?[isgb]=.*");

    static List<TagDefinition> parse(
            String text, Map<String, String> individual, double sampling, int queue) {
        List<TagDefinition> tags = new ArrayList<>();
        Map<String, String> aliases = new HashMap<>();
        Map<TagAddress, String> nodes = new HashMap<>();
        String input = text == null ? "" : text;
        int start = firstNonSpace(input, 0);
        int bom = input.startsWith("\uFEFF", start) ? start : -1;
        if (bom >= 0) start = firstNonSpace(input, bom + 1);
        boolean json = input.startsWith("[", start) || input.startsWith("{", start);
        if (json || bom >= 0) input = normalizePadding(input, start, bom);
        if (json) {
            JsonNode array;
            try {
                array = TagDefinition.readJson(input);
            } catch (JsonProcessingException e) {
                throw invalidJson(e.getLocation());
            }
            if (!array.isArray())
                throw new IllegalArgumentException(
                        "Tags: JSON must be an array of NodeIds or tag objects");
            for (int i = 0; i < array.size(); i++) {
                String source = "Tags entry " + (i + 1);
                try {
                    JsonNode entry = array.get(i);
                    TagDefinition tag;
                    if (entry.isTextual()) {
                        tag = TagDefinition.parseJsonString(entry.textValue(), sampling, queue);
                    } else if (entry.isObject()) {
                        JsonNode name = entry.get("alias");
                        if (name != null
                                && (!name.isTextual() || name.textValue().trim().isEmpty()))
                            throw new IllegalArgumentException("alias must be a nonempty string");
                        String alias =
                                name == null
                                        ? entry.path("nodeId").textValue()
                                        : name.textValue().trim();
                        tag = TagDefinition.parseOptions(alias, entry, sampling, queue, true);
                    } else
                        throw new IllegalArgumentException(
                                "Expected a NodeId string or tag object");
                    add(tags, aliases, nodes, tag, source);
                } catch (IllegalArgumentException e) {
                    throw at(source, e);
                }
            }
        } else {
            String[] lines = LINE_BREAK.split(input, -1);
            for (int i = 0; i < lines.length; i++) {
                String line = lines[i].trim();
                if (line.isEmpty() || line.startsWith("#")) continue;
                String source = "Tags line " + (i + 1);
                try {
                    String alias = line, value = line;
                    // A NodeId may itself contain pipes, commas, semicolons or equals signs.
                    // Recognize a complete NodeId prefix before considering the alias separator.
                    int separator = line.indexOf('|');
                    if (separator >= 0
                            && !line.startsWith("nsu=")
                            && !NODE_ID.matcher(line).matches()) {
                        alias = line.substring(0, separator).trim();
                        value = line.substring(separator + 1).trim();
                    }
                    add(
                            tags,
                            aliases,
                            nodes,
                            TagDefinition.parse(alias, value, sampling, queue),
                            source);
                } catch (IllegalArgumentException e) {
                    throw at(source, e);
                }
            }
        }
        for (Map.Entry<String, String> entry : new TreeMap<>(individual).entrySet()) {
            String source = "Tag property '" + entry.getKey() + "'";
            try {
                add(
                        tags,
                        aliases,
                        nodes,
                        TagDefinition.parse(entry.getKey(), entry.getValue(), sampling, queue),
                        source);
            } catch (IllegalArgumentException e) {
                throw at(source, e);
            }
        }
        if (tags.isEmpty())
            throw new IllegalArgumentException(
                    "Enter at least one NodeId in Tags or add an individual tag property");
        return tags;
    }

    private static int firstNonSpace(String text, int start) {
        while (start < text.length() && text.charAt(start) <= ' ') start++;
        return start;
    }

    private static String normalizePadding(String input, int start, int bom) {
        int end = input.length();
        while (end > start && input.charAt(end - 1) <= ' ') end--;
        StringBuilder padded = replacePadding(input, 0, start, null);
        padded = replacePadding(input, end, input.length(), padded);
        if (padded == null) return input;
        // Removing the BOM between CR and LF would merge two line breaks.
        if (bom >= 0 && !input.startsWith("\r\uFEFF\n", bom - 1)) padded.deleteCharAt(bom);
        return padded.toString();
    }

    private static StringBuilder replacePadding(
            String input, int from, int to, StringBuilder padded) {
        // Preserve the positions of characters formerly accepted by String.trim().
        for (int i = from; i < to; i++) {
            if (" \t\r\n".indexOf(input.charAt(i)) >= 0) continue;
            if (padded == null) padded = new StringBuilder(input);
            padded.setCharAt(i, ' ');
        }
        return padded;
    }

    private static IllegalArgumentException invalidJson(JsonLocation location) {
        String message = "Tags: invalid JSON array";
        if (location != null && location.getLineNr() > 0 && location.getColumnNr() > 0)
            message += " at line " + location.getLineNr() + ", column " + location.getColumnNr();
        return new IllegalArgumentException(message);
    }

    private static void add(
            List<TagDefinition> tags,
            Map<String, String> aliases,
            Map<TagAddress, String> nodes,
            TagDefinition tag,
            String source) {
        if (aliases.containsKey(tag.alias()))
            throw new IllegalArgumentException(
                    "Duplicate alias '"
                            + tag.alias()
                            + "'; already defined at "
                            + aliases.get(tag.alias()));
        if (nodes.containsKey(tag.address()))
            throw new IllegalArgumentException(
                    "Duplicate NodeId; already defined at " + nodes.get(tag.address()));
        aliases.put(tag.alias(), source);
        nodes.put(tag.address(), source);
        tags.add(tag);
    }

    private static IllegalArgumentException at(String source, IllegalArgumentException cause) {
        return new IllegalArgumentException(source + ": " + cause.getMessage());
    }
}
