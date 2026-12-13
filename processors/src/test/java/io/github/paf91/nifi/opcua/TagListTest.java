/* SPDX-License-Identifier: Apache-2.0 */
package io.github.paf91.nifi.opcua;

import static org.junit.jupiter.api.Assertions.*;

import org.apache.nifi.util.TestRunner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.*;

class TagListTest {
    private List<TagDefinition> parse(String text) {
        return TagList.parse(text, Collections.emptyMap(), 1000, 100);
    }

    @Test
    void keepsSyntacticPaddingCompatibleInBareJsonNodeIds() {
        for (String id :
                Arrays.asList(
                        "ns=2;i=7", "ns=2;g=d8585bef-1dc2-4cc2-a021-355d030c9f00", "ns=2;b=AQID")) {
            TagDefinition padded = parse("[\" " + id + "  \"]").get(0);
            assertEquals(id, padded.alias());
            assertEquals(parse("[\"" + id + "\"]").get(0).nodeId(), padded.nodeId());
        }
        TagDefinition tag = parse("[\" ns=2;s=Pump A \"]").get(0);
        assertEquals("Pump A ", tag.nodeId().getIdentifier());
        assertEquals("ns=2;s=Pump A ", tag.alias());
    }

    @Test
    void acceptsPastedLinesCommentsAliasesAndWindowsNewlines() {
        List<TagDefinition> tags =
                parse(
                        "\uFEFF# Discrete signals\r\n\r\n"
                                + "DemoSwitch | ns=2;s=Demo.Boolean\r\n"
                                + "ns=0;i=2258\r\n");
        assertEquals(2, tags.size());
        assertEquals("DemoSwitch", tags.get(0).alias());
        assertEquals("ns=0;i=2258", tags.get(1).alias());
        assertEquals(1000, tags.get(0).samplingIntervalMs());
    }

    @Test
    void preservesPunctuationAndUnicodeInNodeIdentifiers() {
        String id = "ns=2;s=Plant|Line=A,B;Signal#sensor_Ω";
        assertEquals(id, parse(id).get(0).nodeId().toParseableString());
        assertEquals(id, parse("Weight | " + id).get(0).nodeId().toParseableString());
    }

    @Test
    void acceptsLargeListAndAppliesProcessorDefaults() {
        StringBuilder lines = new StringBuilder();
        for (int i = 0; i < 1000; i++)
            lines.append("Tag").append(i).append(" | ns=2;s=Tag").append(i).append('\n');
        List<TagDefinition> tags = TagList.parse(lines.toString(), Collections.emptyMap(), 250, 20);
        assertEquals(1000, tags.size());
        assertEquals("Tag999", tags.get(999).alias());
        assertEquals(250, tags.get(999).samplingIntervalMs());
        assertEquals(20, tags.get(999).queueSize());
    }

    @Test
    void parsesJsonOptionsAndOptionalAliases() {
        List<TagDefinition> tags =
                parse(
                        "[\"ns=0;i=2258\",{\"alias\":\"DemoSwitch\",\"nodeId\":\"ns=2;s=DemoSwitch\",\"samplingIntervalMs\":0,\"queueSize\":50,\"discardOldest\":false},{\"nodeId\":\"ns=2;s=Example.Pump.Running\"}]");
        assertEquals(3, tags.size());
        assertEquals("DemoSwitch", tags.get(1).alias());
        assertEquals(0, tags.get(1).samplingIntervalMs());
        assertEquals(50, tags.get(1).queueSize());
        assertFalse(tags.get(1).discardOldest());
        assertEquals("ns=2;s=Example.Pump.Running", tags.get(2).alias());
    }

    @Test
    void bulkAndIndividualOptionsAgreeButOnlyBulkAcceptsAnAlias() {
        String options =
                "\"nodeId\":\"ns=2;s=Pump \",\"samplingIntervalMs\":86400000,"
                        + "\"queueSize\":1000000,\"discardOldest\":false,"
                        + "\"deadbandType\":\"Percent\",\"deadbandValue\":100";
        String aliased = "{\"alias\":\" Pump \"," + options + "}";
        TagDefinition bulk = parse("[" + aliased + "]").get(0);
        TagDefinition individual = TagDefinition.parse("Pump", "{" + options + "}", 1000, 100);
        for (TagDefinition tag : Arrays.asList(bulk, individual)) {
            assertEquals("Pump", tag.alias());
            assertEquals("Pump ", tag.nodeId().getIdentifier());
            assertEquals(86400000, tag.samplingIntervalMs());
            assertEquals(1000000, tag.queueSize());
            assertFalse(tag.discardOldest());
            assertEquals(2, tag.filter().getDeadbandType().intValue());
            assertEquals(100, tag.filter().getDeadbandValue());
        }
        assertThrows(
                IllegalArgumentException.class,
                () -> TagDefinition.parse("Pump", aliased, 1000, 100));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "\"unknown\":true",
                "\"samplingIntervalMs\":\"1\"",
                "\"samplingIntervalMs\":86400000.5",
                "\"samplingIntervalMs\":1e999",
                "\"queueSize\":1.0",
                "\"queueSize\":1000001",
                "\"queueSize\":4294967297",
                "\"discardOldest\":1",
                "\"deadbandType\":\"Absolute\",\"deadbandValue\":1e999"
            })
    void rejectsInvalidOptionsInBothForms(String option) {
        String object = "{\"nodeId\":\"i=2258\"," + option + "}";
        assertThrows(IllegalArgumentException.class, () -> parse("[" + object + "]"));
        assertThrows(
                IllegalArgumentException.class,
                () -> TagDefinition.parse("tag", object, 1000, 100));
    }

    @Test
    void individualJsonRejectsDuplicateKeysAndTrailingTokens() {
        for (String invalid :
                Arrays.asList(
                        "{\"nodeId\":\"i=2258\",\"nodeId\":\"i=2259\"}",
                        "{\"nodeId\":\"i=2258\"} {}"))
            assertThrows(
                    IllegalArgumentException.class,
                    () -> TagDefinition.parse("tag", invalid, 1000, 100));
    }

    @Test
    void bothJsonFormsPreserveTrailingSpacesInStringIdentifiers() {
        String padded = "ns=2;s=Pump A ";
        String unpadded = "ns=2;s=Pump A";
        List<TagDefinition> tags =
                parse("[\"" + padded + "\",{\"alias\":\"other\",\"nodeId\":\"" + unpadded + "\"}]");
        assertEquals("Pump A ", tags.get(0).nodeId().getIdentifier());
        assertEquals("Pump A", tags.get(1).nodeId().getIdentifier());
        assertEquals(
                tags.get(0).nodeId(), parse("[{\"nodeId\":\"" + padded + "\"}]").get(0).nodeId());
        assertTrue(
                assertThrows(
                                IllegalArgumentException.class,
                                () ->
                                        parse(
                                                "[\""
                                                        + padded
                                                        + "\",{\"alias\":\"other\",\"nodeId\":\""
                                                        + padded
                                                        + "\"}]"))
                        .getMessage()
                        .contains("Duplicate NodeId"));
    }

    @Test
    void mergesIndividualPropertiesAndRejectsDuplicatesAcrossInputs() {
        assertEquals(
                2,
                TagList.parse(
                                "ns=0;i=2258",
                                Collections.singletonMap("DemoSwitch", "ns=2;s=DemoSwitch"),
                                1000,
                                100)
                        .size());
        assertTrue(
                assertThrows(
                                IllegalArgumentException.class,
                                () ->
                                        TagList.parse(
                                                "DemoSwitch | ns=2;s=DemoSwitch",
                                                Collections.singletonMap(
                                                        "DemoSwitch",
                                                        "ns=2;s=Example.Pump.Running"),
                                                1000,
                                                100))
                        .getMessage()
                        .contains("Duplicate alias"));
        assertTrue(
                assertThrows(
                                IllegalArgumentException.class,
                                () ->
                                        TagList.parse(
                                                "DemoSwitch | ns=2;s=DemoSwitch",
                                                Collections.singletonMap(
                                                        "another", "ns=2;s=DemoSwitch"),
                                                1000,
                                                100))
                        .getMessage()
                        .contains("Duplicate NodeId"));
        assertThrows(IllegalArgumentException.class, () -> parse("i=2258\nns=0;i=2258"));
    }

    @Test
    void acceptsLegacyPaddingOutsideJsonArrays() {
        assertEquals("i=2258", parse("\f[\"i=2258\"]").get(0).alias());
        assertEquals("i=2258", parse("[\"i=2258\"]\f").get(0).alias());
    }

    @Test
    void reportsOnlyTheJsonLocationIncludingPaddingAndBlankLines() {
        assertAll(
                () -> assertInvalidJsonAt("\r\n\uFEFF [\r\"s=private-value\",\r\n  @]", 4, 3),
                () -> assertInvalidJsonAt("\n  [\n  @]\f", 3, 3),
                () -> assertInvalidJsonAt("\r\n\n  [@]\f", 3, 4),
                () -> assertInvalidJsonAt("\r\uFEFF\n[@]", 3, 2));
    }

    private void assertInvalidJsonAt(String input, int line, int column) {
        IllegalArgumentException error =
                assertThrows(IllegalArgumentException.class, () -> parse(input));
        assertEquals(
                "Tags: invalid JSON array at line " + line + ", column " + column,
                error.getMessage());
        assertNull(error.getCause());
    }

    @Test
    void reportsLineOrEntryAndRejectsMalformedOrEmptyLists() {
        assertTrue(
                assertThrows(
                                IllegalArgumentException.class,
                                () -> parse("\r\uFEFF\nns=0;i=2258\r\n# comment\rinvalid"))
                        .getMessage()
                        .startsWith("Tags line 5:"));
        assertTrue(
                assertThrows(
                                IllegalArgumentException.class,
                                () ->
                                        parse(
                                                "[\"ns=0;i=2258\",{\"nodeId\":\"ns=2;s=A\",\"queueSize\":0}]"))
                        .getMessage()
                        .startsWith("Tags entry 2:"));
        for (String invalid :
                Arrays.asList(
                        "",
                        "# no tags",
                        "[]",
                        "{}",
                        "[null]",
                        "[42]",
                        "[{}]",
                        "[{\"alias\":\" \",\"nodeId\":\"i=2258\"}]",
                        "[{\"alias\":false,\"nodeId\":\"i=2258\"}]",
                        "[\"i=2258\"] trailing",
                        "[{\"nodeId\":\"i=2258\",\"nodeId\":\"i=2259\"}]")) {
            assertThrows(IllegalArgumentException.class, () -> parse(invalid), invalid);
        }
    }

    @Test
    void validatesBulkOnlyConfigurationAndOptionalApplicationUri() {
        TestRunner runner = ProcessorTest.configured(new ProcessorTest.OfflineProcessor());
        runner.removeProperty("DemoSwitch");
        runner.removeProperty(ConsumeOPCUA.APPLICATION_URI);
        runner.setProperty(ConsumeOPCUA.TAG_LIST, "DemoSwitch | ns=2;s=Demo.Boolean");
        runner.assertValid();
        runner.setProperty("DemoSwitch", "ns=2;s=another");
        runner.assertNotValid();
        runner.removeProperty("DemoSwitch");
        runner.setProperty(ConsumeOPCUA.TAG_LIST, "# empty list");
        runner.assertNotValid();
        runner.setProperty(ConsumeOPCUA.TAG_LIST, "[\"ns=0;i=2258\"]");
        runner.assertValid();
    }
}
