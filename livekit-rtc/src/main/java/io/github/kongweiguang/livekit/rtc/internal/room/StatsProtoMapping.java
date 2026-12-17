/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.room;

import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.EnumValueDescriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Message;
import io.github.kongweiguang.livekit.rtc.internal.proto.GetSessionStatsCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.RtcStats;
import io.github.kongweiguang.livekit.rtc.internal.proto.RtcStatsData;
import io.github.kongweiguang.livekit.rtc.stats.RtcStatsReport;
import io.github.kongweiguang.livekit.rtc.stats.RtcStatsType;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Converts internal protobuf {@code RtcStats} trees into immutable,
 * protobuf-free public {@link io.github.kongweiguang.livekit.rtc.stats.RtcStats}
 * records without dropping any populated field.
 *
 * <p>Reflection over proto descriptors is used deliberately so every variant
 * and every scalar/nested/map/repeated field is preserved uniformly while the
 * public API stays free of generated proto types.
 */
public final class StatsProtoMapping {

    private StatsProtoMapping() {
    }

    public static RtcStatsReport toReport(GetSessionStatsCallback.Result result) {
        if (result == null) {
            return new RtcStatsReport(List.of(), List.of());
        }
        return new RtcStatsReport(
                toStatsList(result.getPublisherStatsList()),
                toStatsList(result.getSubscriberStatsList()));
    }

    public static List<io.github.kongweiguang.livekit.rtc.stats.RtcStats> toStatsList(
            List<RtcStats> protoStats) {
        if (protoStats == null || protoStats.isEmpty()) {
            return List.of();
        }
        List<io.github.kongweiguang.livekit.rtc.stats.RtcStats> converted =
                new ArrayList<>(protoStats.size());
        for (RtcStats proto : protoStats) {
            converted.add(toRtcStats(proto));
        }
        return List.copyOf(converted);
    }

    public static io.github.kongweiguang.livekit.rtc.stats.RtcStats toRtcStats(RtcStats proto) {
        if (proto == null) {
            return new io.github.kongweiguang.livekit.rtc.stats.RtcStats(
                    "", 0L, RtcStatsType.UNKNOWN, Map.of());
        }
        RtcStatsType type = typeOf(proto);
        Message variant = variantOf(proto);
        String id = "";
        long timestamp = 0L;
        Map<String, Object> values = Map.of();
        if (variant != null) {
            FieldDescriptor rtcField = variant.getDescriptorForType().findFieldByName("rtc");
            if (rtcField != null) {
                Object rtcValue = variant.getField(rtcField);
                if (rtcValue instanceof RtcStatsData rtc) {
                    id = rtc.getId();
                    timestamp = rtc.getTimestamp();
                }
            }
            values = convertMessage(variant);
        }
        return new io.github.kongweiguang.livekit.rtc.stats.RtcStats(
                id, timestamp, type, values);
    }

    private static RtcStatsType typeOf(RtcStats proto) {
        return switch (proto.getStatsCase()) {
            case CODEC -> RtcStatsType.CODEC;
            case INBOUND_RTP -> RtcStatsType.INBOUND_RTP;
            case OUTBOUND_RTP -> RtcStatsType.OUTBOUND_RTP;
            case REMOTE_INBOUND_RTP -> RtcStatsType.REMOTE_INBOUND_RTP;
            case REMOTE_OUTBOUND_RTP -> RtcStatsType.REMOTE_OUTBOUND_RTP;
            case MEDIA_SOURCE -> RtcStatsType.MEDIA_SOURCE;
            case MEDIA_PLAYOUT -> RtcStatsType.MEDIA_PLAYOUT;
            case PEER_CONNECTION -> RtcStatsType.PEER_CONNECTION;
            case DATA_CHANNEL -> RtcStatsType.DATA_CHANNEL;
            case TRANSPORT -> RtcStatsType.TRANSPORT;
            case CANDIDATE_PAIR -> RtcStatsType.CANDIDATE_PAIR;
            case LOCAL_CANDIDATE -> RtcStatsType.LOCAL_CANDIDATE;
            case REMOTE_CANDIDATE -> RtcStatsType.REMOTE_CANDIDATE;
            case CERTIFICATE -> RtcStatsType.CERTIFICATE;
            case STREAM -> RtcStatsType.STREAM;
            case TRACK -> RtcStatsType.TRACK;
            default -> RtcStatsType.UNKNOWN;
        };
    }

    private static Message variantOf(RtcStats proto) {
        return switch (proto.getStatsCase()) {
            case CODEC -> proto.getCodec();
            case INBOUND_RTP -> proto.getInboundRtp();
            case OUTBOUND_RTP -> proto.getOutboundRtp();
            case REMOTE_INBOUND_RTP -> proto.getRemoteInboundRtp();
            case REMOTE_OUTBOUND_RTP -> proto.getRemoteOutboundRtp();
            case MEDIA_SOURCE -> proto.getMediaSource();
            case MEDIA_PLAYOUT -> proto.getMediaPlayout();
            case PEER_CONNECTION -> proto.getPeerConnection();
            case DATA_CHANNEL -> proto.getDataChannel();
            case TRANSPORT -> proto.getTransport();
            case CANDIDATE_PAIR -> proto.getCandidatePair();
            case LOCAL_CANDIDATE -> proto.getLocalCandidate();
            case REMOTE_CANDIDATE -> proto.getRemoteCandidate();
            case CERTIFICATE -> proto.getCertificate();
            case STREAM -> proto.getStream();
            case TRACK -> proto.getTrack();
            default -> null;
        };
    }

    private static Map<String, Object> convertMessage(Message message) {
        Descriptor descriptor = message.getDescriptorForType();
        Map<String, Object> result = new LinkedHashMap<>();
        for (Map.Entry<FieldDescriptor, Object> entry : message.getAllFields().entrySet()) {
            FieldDescriptor field = entry.getKey();
            result.put(field.getName(), convertFieldValue(field, entry.getValue()));
        }
        return result.isEmpty() ? Map.of() : Collections.unmodifiableMap(result);
    }

    private static Object convertFieldValue(FieldDescriptor field, Object value) {
        if (value == null) {
            return null;
        }
        if (field.isMapField()) {
            return convertMapField(field, value);
        }
        if (field.isRepeated()) {
            if (value instanceof List<?> list) {
                List<Object> converted = new ArrayList<>(list.size());
                for (Object item : list) {
                    converted.add(convertSingular(field, item));
                }
                return Collections.unmodifiableList(converted);
            }
            return convertSingular(field, value);
        }
        return convertSingular(field, value);
    }

    private static Object convertMapField(FieldDescriptor field, Object value) {
        Descriptor entryDescriptor = field.getMessageType();
        FieldDescriptor keyField = entryDescriptor.findFieldByName("key");
        FieldDescriptor valueField = entryDescriptor.findFieldByName("value");
        Map<Object, Object> converted = new LinkedHashMap<>();
        if (value instanceof Map<?, ?> map) {
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                converted.put(
                        keyToString(entry.getKey()),
                        convertMapScalar(valueField, entry.getValue()));
            }
        } else if (value instanceof List<?> entries) {
            for (Object item : entries) {
                if (item instanceof Message entryMessage && keyField != null && valueField != null) {
                    Object key = entryMessage.getField(keyField);
                    Object mapValue = entryMessage.getField(valueField);
                    converted.put(keyToString(key), convertMapScalar(valueField, mapValue));
                }
            }
        }
        return converted.isEmpty() ? Map.of() : Collections.unmodifiableMap(converted);
    }

    private static String keyToString(Object key) {
        if (key instanceof String string) {
            return string;
        }
        return String.valueOf(key);
    }

    private static Object convertMapScalar(FieldDescriptor valueField, Object value) {
        if (value instanceof Message message) {
            return convertMessage(message);
        }
        if (value instanceof EnumValueDescriptor enumValue) {
            return enumValue.getName();
        }
        if (value instanceof ByteString bytes) {
            return bytes.toByteArray();
        }
        if (valueField != null) {
            return normalizeScalar(valueField, value);
        }
        return value;
    }

    private static Object convertSingular(FieldDescriptor field, Object value) {
        if (value instanceof Message message) {
            return convertMessage(message);
        }
        if (value instanceof EnumValueDescriptor enumValue) {
            return enumValue.getName();
        }
        if (value instanceof ByteString bytes) {
            return bytes.toByteArray();
        }
        return normalizeScalar(field, value);
    }

    /**
     * Normalizes protobuf unsigned scalars using the field descriptor so
     * uint32/fixed32 never surface as negative signed ints and high-bit
     * uint64/fixed64 values become non-negative BigInteger instead of
     * negative signed longs. Smaller unsigned values stay ergonomic Numbers.
     */
    private static Object normalizeScalar(FieldDescriptor field, Object value) {
        if (value instanceof Integer intValue) {
            return switch (field.getType()) {
                case UINT32, FIXED32 -> Integer.toUnsignedLong(intValue);
                default -> value;
            };
        }
        if (value instanceof Long longValue) {
            return switch (field.getType()) {
                case UINT64, FIXED64 -> longValue >= 0L
                        ? longValue
                        : new BigInteger(Long.toUnsignedString(longValue));
                default -> value;
            };
        }
        return value;
    }
}
