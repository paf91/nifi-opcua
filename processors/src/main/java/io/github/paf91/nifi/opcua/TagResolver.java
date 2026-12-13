/* SPDX-License-Identifier: Apache-2.0 */
package io.github.paf91.nifi.opcua;

import org.eclipse.milo.opcua.stack.core.types.builtin.*;

import java.util.*;

final class TagResolver {
    static boolean needsNamespaces(List<TagDefinition> tags) {
        return tags.stream().anyMatch(tag -> tag.address().namespaceUri() != null);
    }

    static String[] namespaceArray(DataValue value) {
        if (value == null
                || value.getStatusCode() == null
                || !value.getStatusCode().isGood()
                || value.getValue() == null
                || !(value.getValue().getValue() instanceof String[]))
            throw new IllegalArgumentException(
                    "Could not read server NamespaceArray as a Good String array"
                            + (value == null ? "" : ": " + value.getStatusCode()));
        return ((String[]) value.getValue().getValue()).clone();
    }

    static List<TagDefinition> resolve(List<TagDefinition> tags, String[] namespaces) {
        List<TagDefinition> resolved = new ArrayList<>(tags.size());
        Map<NodeId, String> seen = new HashMap<>();
        boolean useIndex = tags.size() > 1 && namespaces != null && namespaces.length > 4;
        Map<String, Integer> indexes = null;
        for (TagDefinition tag : tags) {
            TagAddress address = tag.address();
            String uri = address.namespaceUri();
            NodeId id;
            try {
                if (!useIndex || uri == null) id = address.resolve(namespaces);
                else {
                    if (indexes == null) indexes = namespaceIndexes(tags, namespaces);
                    id = address.resolve(indexes.get(uri));
                }
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("Tag '" + tag.alias() + "': " + e.getMessage());
            }
            String previous = seen.put(id, tag.alias());
            if (previous != null)
                throw new IllegalArgumentException(
                        "Tags '"
                                + previous
                                + "' and '"
                                + tag.alias()
                                + "' resolve to the same NodeId "
                                + id.toParseableString());
            resolved.add(tag.resolved(id));
        }
        return resolved;
    }

    private static Map<String, Integer> namespaceIndexes(
            List<TagDefinition> tags, String[] namespaces) {
        Map<String, Integer> indexes = new HashMap<>();
        for (TagDefinition tag : tags) {
            String uri = tag.address().namespaceUri();
            if (uri != null) indexes.put(uri, TagAddress.MISSING);
        }
        // Record ambiguous matches here and report errors in configured tag order.
        if (namespaces != null) {
            for (int i = 0; i < namespaces.length; i++) {
                String uri = namespaces[i];
                Integer previous = indexes.get(uri);
                if (previous != null)
                    indexes.put(uri, previous == TagAddress.MISSING ? i : TagAddress.AMBIGUOUS);
            }
        }
        return indexes;
    }
}
