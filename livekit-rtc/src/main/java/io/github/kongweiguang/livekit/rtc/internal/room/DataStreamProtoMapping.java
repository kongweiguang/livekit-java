/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.room;

import io.github.kongweiguang.livekit.rtc.data.ByteStreamInfo;
import io.github.kongweiguang.livekit.rtc.data.SendFileOptions;
import io.github.kongweiguang.livekit.rtc.data.SendTextOptions;
import io.github.kongweiguang.livekit.rtc.data.StreamBytesOptions;
import io.github.kongweiguang.livekit.rtc.data.StreamTextOptions;
import io.github.kongweiguang.livekit.rtc.data.TextStreamInfo;
import io.github.kongweiguang.livekit.rtc.data.TranscriptionSegment;
import java.util.ArrayList;
import java.util.List;

/**
 * Translates public data-stream/transcription value types to generated
 * protobuf messages without widening public API signatures with internal types.
 */
public final class DataStreamProtoMapping {

    private DataStreamProtoMapping() {
    }

    public static TextStreamInfo textInfo(
            io.github.kongweiguang.livekit.rtc.internal.proto.TextStreamInfo info) {
        return new TextStreamInfo(
                info.getStreamId(),
                info.getMimeType(),
                info.getTopic(),
                info.getTimestamp(),
                info.hasTotalLength() ? info.getTotalLength() : null,
                info.getAttributesMap(),
                info.getAttachedStreamIdsList());
    }

    public static ByteStreamInfo byteInfo(
            io.github.kongweiguang.livekit.rtc.internal.proto.ByteStreamInfo info) {
        return new ByteStreamInfo(
                info.getStreamId(),
                info.getMimeType(),
                info.getTopic(),
                info.getTimestamp(),
                info.hasTotalLength() ? info.getTotalLength() : null,
                info.getAttributesMap(),
                info.getName());
    }

    public static io.github.kongweiguang.livekit.rtc.internal.proto.StreamTextOptions
            sendTextOptions(String topic, SendTextOptions options, String senderIdentity) {
        io.github.kongweiguang.livekit.rtc.internal.proto.StreamTextOptions.Builder builder =
                io.github.kongweiguang.livekit.rtc.internal.proto.StreamTextOptions.newBuilder()
                .setTopic(topic == null ? "" : topic)
                .setCompress(options.compress());
        options.attributes().forEach(builder::putAttributes);
        if (!options.destinationIdentities().isEmpty()) {
            builder.addAllDestinationIdentities(options.destinationIdentities());
        }
        if (options.streamId() != null && !options.streamId().isEmpty()) {
            builder.setId(options.streamId());
        }
        if (options.replyToStreamId() != null && !options.replyToStreamId().isEmpty()) {
            builder.setReplyToStreamId(options.replyToStreamId());
        }
        if (!options.attachments().isEmpty()) {
            builder.addAllAttachedStreamIds(options.attachments());
        }
        if (senderIdentity != null && !senderIdentity.isEmpty()) {
            builder.setSenderIdentity(senderIdentity);
        }
        return builder.buildPartial();
    }

    public static io.github.kongweiguang.livekit.rtc.internal.proto.StreamTextOptions
            streamTextOptions(String topic, StreamTextOptions options, String senderIdentity) {
        io.github.kongweiguang.livekit.rtc.internal.proto.StreamTextOptions.Builder builder =
                io.github.kongweiguang.livekit.rtc.internal.proto.StreamTextOptions.newBuilder()
                .setTopic(topic == null ? "" : topic);
        options.attributes().forEach(builder::putAttributes);
        if (!options.destinationIdentities().isEmpty()) {
            builder.addAllDestinationIdentities(options.destinationIdentities());
        }
        if (options.streamId() != null && !options.streamId().isEmpty()) {
            builder.setId(options.streamId());
        }
        if (options.replyToStreamId() != null && !options.replyToStreamId().isEmpty()) {
            builder.setReplyToStreamId(options.replyToStreamId());
        }
        if (!options.attachments().isEmpty()) {
            builder.addAllAttachedStreamIds(options.attachments());
        }
        if (options.compress() != null) {
            builder.setCompress(options.compress());
        }
        if (senderIdentity != null && !senderIdentity.isEmpty()) {
            builder.setSenderIdentity(senderIdentity);
        }
        return builder.buildPartial();
    }

    public static io.github.kongweiguang.livekit.rtc.internal.proto.StreamByteOptions
            streamBytesOptions(
                    String name, String topic, StreamBytesOptions options,
                    String senderIdentity) {
        io.github.kongweiguang.livekit.rtc.internal.proto.StreamByteOptions.Builder builder =
                io.github.kongweiguang.livekit.rtc.internal.proto.StreamByteOptions.newBuilder()
                .setTopic(topic == null ? "" : topic)
                .setName(name == null ? "" : name)
                .setMimeType(options.mimeType());
        options.attributes().forEach(builder::putAttributes);
        if (!options.destinationIdentities().isEmpty()) {
            builder.addAllDestinationIdentities(options.destinationIdentities());
        }
        if (options.streamId() != null && !options.streamId().isEmpty()) {
            builder.setId(options.streamId());
        }
        if (options.totalSize() != null) {
            builder.setTotalLength(options.totalSize());
        }
        if (options.compress() != null) {
            builder.setCompress(options.compress());
        }
        if (senderIdentity != null && !senderIdentity.isEmpty()) {
            builder.setSenderIdentity(senderIdentity);
        }
        return builder.buildPartial();
    }

    public static io.github.kongweiguang.livekit.rtc.internal.proto.StreamByteOptions
            sendFileOptions(
                    String fileName, String mimeType, String topic, SendFileOptions options,
                    String senderIdentity) {
        io.github.kongweiguang.livekit.rtc.internal.proto.StreamByteOptions.Builder builder =
                io.github.kongweiguang.livekit.rtc.internal.proto.StreamByteOptions.newBuilder()
                .setTopic(topic == null ? "" : topic)
                .setName(fileName)
                .setMimeType(mimeType)
                .setCompress(options.compress());
        options.attributes().forEach(builder::putAttributes);
        if (!options.destinationIdentities().isEmpty()) {
            builder.addAllDestinationIdentities(options.destinationIdentities());
        }
        if (options.streamId() != null && !options.streamId().isEmpty()) {
            builder.setId(options.streamId());
        }
        if (senderIdentity != null && !senderIdentity.isEmpty()) {
            builder.setSenderIdentity(senderIdentity);
        }
        return builder.buildPartial();
    }

    public static List<io.github.kongweiguang.livekit.rtc.internal.proto.TranscriptionSegment>
            transcriptionSegments(List<TranscriptionSegment> segments) {
        List<io.github.kongweiguang.livekit.rtc.internal.proto.TranscriptionSegment> result =
                new ArrayList<>(segments.size());
        for (TranscriptionSegment segment : segments) {
            result.add(io.github.kongweiguang.livekit.rtc.internal.proto.TranscriptionSegment
                    .newBuilder()
                    .setId(segment.id())
                    .setText(segment.text())
                    .setStartTime(segment.startTime())
                    .setEndTime(segment.endTime())
                    .setFinal(segment.isFinal())
                    .setLanguage(segment.language())
                    .buildPartial());
        }
        return result;
    }
}
