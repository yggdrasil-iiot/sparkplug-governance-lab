package yggdrasil.sparkplug.uns;

import static org.junit.jupiter.api.Assertions.*;

import java.math.BigInteger;
import java.util.Date;

import org.eclipse.tahu.message.model.MetricDataType;
import org.junit.jupiter.api.Test;

class JsonValuesTest {

    @Test void integersBeyondTwoToThe53_becomeStrings() {
        assertTrue(JsonValues.encode(MetricDataType.Int64, 1L << 53).isNumber());
        assertEquals("9007199254740993", JsonValues.encode(MetricDataType.Int64, (1L << 53) + 1).asText());
        assertEquals("-9007199254740993", JsonValues.encode(MetricDataType.Int64, -(1L << 53) - 1).asText());
        assertEquals("18446744073709551615",
                JsonValues.encode(MetricDataType.UInt64, new BigInteger("18446744073709551615")).asText());
        assertTrue(JsonValues.encode(MetricDataType.UInt64, BigInteger.TEN).isNumber());
        assertTrue(JsonValues.encode(MetricDataType.UInt32, 4294967295L).isNumber());
    }

    @Test void nanAndInfinities_becomeStrings() {
        assertEquals("NaN", JsonValues.encode(MetricDataType.Double, Double.NaN).asText());
        assertEquals("Infinity", JsonValues.encode(MetricDataType.Double, Double.POSITIVE_INFINITY).asText());
        assertEquals("-Infinity", JsonValues.encode(MetricDataType.Float, Float.NEGATIVE_INFINITY).asText());
        assertEquals(0.1f, JsonValues.encode(MetricDataType.Float, 0.1f).floatValue());
    }

    @Test void dateTimeIsEpochMillis_nullIsNull() {
        assertEquals(1234L, JsonValues.encode(MetricDataType.DateTime, new Date(1234)).asLong());
        assertTrue(JsonValues.encode(MetricDataType.Double, null).isNull());
    }

    @Test void bytesAndStructuredTypes_areNotPublishedInV1() {
        assertFalse(JsonValues.supported(MetricDataType.Bytes));
        assertFalse(JsonValues.supported(MetricDataType.Template));
        assertFalse(JsonValues.supported(MetricDataType.DataSet));
        assertThrows(IllegalArgumentException.class, () -> JsonValues.encode(MetricDataType.Bytes, new byte[0]));
    }
}
