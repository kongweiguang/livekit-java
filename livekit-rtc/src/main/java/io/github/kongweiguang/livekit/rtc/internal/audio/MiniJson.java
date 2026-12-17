/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.audio;

import java.lang.reflect.Array;
import java.util.Map;

/**
 * Minimal JSON serializer for the small option maps passed to native audio
 * filters ({@code audio_filter_options}). Avoids adding Jackson/Gson to the
 * core SDK dependency tree while still producing valid, escaped JSON.
 */
public final class MiniJson {

    private MiniJson() {
    }

    public static String stringify(Object value) {
        StringBuilder out = new StringBuilder(64);
        write(out, value);
        return out.toString();
    }

    private static void write(StringBuilder out, Object value) {
        if (value == null) {
            out.append("null");
        } else if (value instanceof String text) {
            writeString(out, text);
        } else if (value instanceof Character ch) {
            writeString(out, String.valueOf(ch));
        } else if (value instanceof Boolean bool) {
            out.append(bool ? "true" : "false");
        } else if (value instanceof Number number) {
            writeNumber(out, number);
        } else if (value instanceof Map<?, ?> map) {
            writeMap(out, map);
        } else if (value instanceof Iterable<?> iterable) {
            writeIterable(out, iterable);
        } else if (value.getClass().isArray()) {
            writeArray(out, value);
        } else if (value instanceof Enum<?> enumValue) {
            writeString(out, enumValue.name());
        } else {
            writeString(out, value.toString());
        }
    }

    private static void writeNumber(StringBuilder out, Number number) {
        if (number instanceof Double d) {
            if (!Double.isFinite(d)) {
                throw new IllegalArgumentException(
                        "Non-finite number is not valid JSON: " + d);
            }
            out.append(Double.toString(d));
        } else if (number instanceof Float f) {
            if (!Float.isFinite(f)) {
                throw new IllegalArgumentException(
                        "Non-finite number is not valid JSON: " + f);
            }
            out.append(Float.toString(f));
        } else {
            out.append(number.toString());
        }
    }

    private static void writeMap(StringBuilder out, Map<?, ?> map) {
        out.append('{');
        boolean first = true;
        for (Map.Entry<?, ?> entry : map.entrySet()) {
            if (!first) {
                out.append(',');
            }
            first = false;
            writeString(out, String.valueOf(entry.getKey()));
            out.append(':');
            write(out, entry.getValue());
        }
        out.append('}');
    }

    private static void writeIterable(StringBuilder out, Iterable<?> iterable) {
        out.append('[');
        boolean first = true;
        for (Object item : iterable) {
            if (!first) {
                out.append(',');
            }
            first = false;
            write(out, item);
        }
        out.append(']');
    }

    private static void writeArray(StringBuilder out, Object array) {
        out.append('[');
        int length = Array.getLength(array);
        for (int i = 0; i < length; i++) {
            if (i > 0) {
                out.append(',');
            }
            write(out, Array.get(array, i));
        }
        out.append(']');
    }

    private static void writeString(StringBuilder out, String text) {
        out.append('"');
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            switch (c) {
                case '"' -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                case '\b' -> out.append("\\b");
                case '\f' -> out.append("\\f");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                default -> {
                    if (c < 0x20) {
                        out.append(String.format("\\u%04x", (int) c));
                    } else {
                        out.append(c);
                    }
                }
            }
        }
        out.append('"');
    }
}
