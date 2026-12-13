package yggdrasil.sparkplug.kafka;

import static org.junit.jupiter.api.Assertions.*;
import yggdrasil.sparkplug.kafka.TopicMapper.UnsAddress;
import org.junit.jupiter.api.Test;

class TopicMapperTest {
    private final TopicMapper mapper = new TopicMapper();

    @Test void map_nodeLevel_decodesIsa95() {
        UnsAddress a = mapper.map("spBv1.0/Acme:Busan:Press/NDATA/L1:GW3");
        assertEquals("Acme", a.enterprise());
        assertEquals("Busan", a.site());
        assertEquals("Press", a.area());
        assertEquals("L1", a.line());
        assertEquals("GW3", a.cell());
        assertNull(a.device());
    }

    @Test void kafkaTopic_joinsHierarchyWithDots() {
        assertEquals("uns.Acme.Busan.Press.L1.GW3",
                mapper.kafkaTopic(mapper.map("spBv1.0/Acme:Busan:Press/NDATA/L1:GW3")));
    }

    @Test void recordKey_nodeLevel_usesReservedNodeAndMetric() {
        UnsAddress a = mapper.map("spBv1.0/Acme:Busan:Press/NDATA/L1:GW3");
        assertEquals("_node/Rpm", mapper.recordKey(a, "Rpm"));
    }

    @Test void map_deviceLevel_capturesDevice() {
        UnsAddress a = mapper.map("spBv1.0/Acme:Busan:Press/DDATA/L1:GW3/Press01");
        assertEquals("Press01", a.device());
        assertEquals("Press01/Rpm", mapper.recordKey(a, "Rpm"));
    }

    @Test void recordKey_deviceNamedLikeCell_doesNotCollideWithNodeKey() {
        UnsAddress node = mapper.map("spBv1.0/Acme:Busan:Press/NDATA/L1:GW3");
        UnsAddress device = mapper.map("spBv1.0/Acme:Busan:Press/DDATA/L1:GW3/GW3");
        assertEquals(mapper.kafkaTopic(node), mapper.kafkaTopic(device));
        assertNotEquals(mapper.recordKey(node, "Rpm"), mapper.recordKey(device, "Rpm"));
    }

    @Test void map_rejectsReservedDevice() {
        assertThrows(IllegalArgumentException.class,
                () -> mapper.map("spBv1.0/Acme:Busan:Press/DDATA/L1:GW3/_node"));   // '_' device IDs are reserved
    }

    @Test void map_rejectsIllegalChars() {
        assertThrows(IllegalArgumentException.class,
                () -> mapper.map("spBv1.0/Acme Inc:Busan:Press/NDATA/L1:GW3"));   // space in identifier
    }

    @Test void map_rejectsMalformedGroup() {
        assertThrows(IllegalArgumentException.class,
                () -> mapper.map("spBv1.0/Acme:Busan/NDATA/L1:GW3"));            // group_id not 3-part
    }

    @Test void map_rejectsEmptyIdentifier() {
        assertThrows(IllegalArgumentException.class,
                () -> mapper.map("spBv1.0/:Busan:Press/NDATA/L1:GW3"));        // empty enterprise segment
    }

    @Test void map_acceptsDeviceLevels_andDeviceCommands() {
        assertEquals("Press:01", mapper.map("spBv1.0/Acme:Busan:Press/DDATA/L1:GW3/Press:01").device());
        assertNull(mapper.map("spBv1.0/Acme:Busan:Press/NCMD/L1:GW3").device());
        assertEquals("Press01", mapper.map("spBv1.0/Acme:Busan:Press/DCMD/L1:GW3/Press01").device());
    }

    @Test void map_rejectsTopicsOutsideSparkplugShape() {
        for (String t : new String[]{
                "spBv2.0/Acme:Busan:Press/NDATA/L1:GW3",              // other namespace
                "spBv1.0/Acme:Busan:Press/XDATA/L1:GW3",              // unknown message type
                "spBv1.0/Acme:Busan:Press/XDATA/L1:GW3/Press01",      // unknown type with a device segment
                "spBv1.0/Acme:Busan:Press/NDATA/L1:GW3/Press01",      // node type with a device
                "spBv1.0/Acme:Busan:Press/DDATA/L1:GW3",              // device type without a device
                "spBv1.0/Acme:Busan:Press/DDATA/L1:GW3/Press01/x",    // extra segment
                "spBv1.0/Acme:Busan:Press/DDATA/L1:GW3/",             // empty device
                "spBv1.0/Acme:Busan:Press:/NDATA/L1:GW3",             // trailing empty level, once dropped by split
                "spBv1.0/Acme:Busan:Press/NDATA/L1:GW3:",             // trailing empty edge level
                "spBv1.0/Acme.Corp:Busan:Press/NDATA/L1:GW3",         // '.' would merge Kafka topics
                "spBv1.0/Acme:Busan:Press/DDATA/L1:GW3/Press::01",    // empty device level
        }) assertThrows(IllegalArgumentException.class, () -> mapper.map(t), t);
    }

    @Test void address_enforcesTheRulesWhenBuiltDirectly() {
        assertThrows(IllegalArgumentException.class, () -> new UnsAddress("Acme", "Busan", "Press", "L1", "GW3", "_node"),
                "a device named like the node key");
        assertThrows(IllegalArgumentException.class, () -> new UnsAddress("Acme", "Busan", "Press", "L1", "G.W3", null));
        assertThrows(IllegalArgumentException.class, () -> new UnsAddress("Acme", "", "Press", "L1", "GW3", null));
        assertEquals("_node/Rpm", mapper.recordKey(new UnsAddress("Acme", "Busan", "Press", "L1", "GW3", null), "Rpm"));
    }

    @Test void dlqKey_putsTheSourceTopicFirst() {
        UnsAddress a = mapper.map("spBv1.0/Acme:Busan:Press/DDATA/L1:GW3/Press01");
        assertEquals("uns.Acme.Busan.Press.L1.GW3/Press01/Rpm", mapper.dlqKey(a, "Rpm"));
    }

    @Test void map_rejectsMalformedEdge() {
        assertThrows(IllegalArgumentException.class,
                () -> mapper.map("spBv1.0/Acme:Busan:Press/NDATA/GW3"));         // edge not Line:Cell format
    }
}
