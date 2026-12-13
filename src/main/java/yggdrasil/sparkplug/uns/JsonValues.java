package yggdrasil.sparkplug.uns;

import java.math.BigInteger;
import java.util.Date;
import java.util.List;

import org.eclipse.tahu.message.model.MetricDataType;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;

/**
 * Value representation rules of the UNS JSON bridge contract v1 (docs/uns-json-bridge-contract.md §4).
 * <ul>
 *   <li>Integers beyond ±2^53 become strings (JSON numbers lose precision there); {@code datatype} tells them apart.</li>
 *   <li>NaN and ±Infinity become the strings "NaN", "Infinity", "-Infinity".</li>
 *   <li>Strings are escaped by the JSON writer.</li>
 *   <li>DateTime becomes epoch milliseconds.</li>
 *   <li>Bytes, File, Template, DataSet, PropertySet and array types are not published in v1: {@link #supported} is false.</li>
 * </ul>
 */
public final class JsonValues {

    static final long MAX_SAFE = 1L << 53;
    private static final BigInteger MAX_SAFE_BIG = BigInteger.valueOf(MAX_SAFE);
    private static final JsonNodeFactory F = JsonNodeFactory.instance;

    private JsonValues() { }

    private static final List<MetricDataType> INTEGERS = List.of(
            MetricDataType.Int8, MetricDataType.Int16, MetricDataType.Int32, MetricDataType.Int64,
            MetricDataType.UInt8, MetricDataType.UInt16, MetricDataType.UInt32);
    private static final List<MetricDataType> TEXTS = List.of(MetricDataType.String, MetricDataType.Text, MetricDataType.UUID);

    /** True when v1 publishes values of this type. */
    public static boolean supported(MetricDataType type) {
        return type != null && (INTEGERS.contains(type) || TEXTS.contains(type)
                || MetricDataType.UInt64.equals(type) || MetricDataType.Float.equals(type)
                || MetricDataType.Double.equals(type) || MetricDataType.Boolean.equals(type)
                || MetricDataType.DateTime.equals(type));
    }

    /** Encodes a value of a supported type; {@code null} becomes JSON null. */
    public static JsonNode encode(MetricDataType type, Object value) {
        if (!supported(type)) throw new IllegalArgumentException("not published in v1: " + type);
        if (value == null) return F.nullNode();
        if (MetricDataType.Float.equals(type)) {
            float f = ((Number) value).floatValue();
            return Float.isNaN(f) || Float.isInfinite(f) ? F.textNode(special(f)) : F.numberNode(f);
        }
        if (MetricDataType.Double.equals(type)) {
            double d = ((Number) value).doubleValue();
            return Double.isNaN(d) || Double.isInfinite(d) ? F.textNode(special(d)) : F.numberNode(d);
        }
        if (MetricDataType.Boolean.equals(type)) return F.booleanNode((Boolean) value);
        if (TEXTS.contains(type)) return F.textNode(value.toString());
        if (MetricDataType.DateTime.equals(type)) {
            return F.numberNode(value instanceof Date ? ((Date) value).getTime() : ((Number) value).longValue());
        }
        if (MetricDataType.UInt64.equals(type)) {
            BigInteger b = value instanceof BigInteger ? (BigInteger) value : BigInteger.valueOf(((Number) value).longValue());
            return b.abs().compareTo(MAX_SAFE_BIG) > 0 ? F.textNode(b.toString()) : F.numberNode(b.longValue());
        }
        long l = ((Number) value).longValue();
        return l > MAX_SAFE || l < -MAX_SAFE ? F.textNode(Long.toString(l)) : F.numberNode(l);
    }

    private static String special(double d) {
        if (Double.isNaN(d)) return "NaN";
        return d > 0 ? "Infinity" : "-Infinity";
    }
}
