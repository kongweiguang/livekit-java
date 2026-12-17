/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.video;

import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import io.github.kongweiguang.livekit.rtc.participant.Participant;
import io.github.kongweiguang.livekit.rtc.track.Track;
import io.github.kongweiguang.livekit.rtc.video.EncodedVideoSource;
import io.github.kongweiguang.livekit.rtc.video.VideoSource;
import java.util.Objects;
import java.util.function.LongFunction;

/**
 * Internal bridge between the public video package and root-domain types
 * ({@code VideoSource}, {@code EncodedVideoSource}, {@code Track},
 * {@code Participant}).
 *
 * <p>Mirrors {@code AudioInternals}: each domain class registers accessors
 * from its static initializer so public video classes can borrow native
 * handles and runtime references without placing {@code internal.*} types in
 * any public method signature.
 */
public final class VideoInternals {

    /** Access to a {@link VideoSource}'s runtime and owned native handle. */
    public interface SourceAccess {
        FfiRuntime runtime(VideoSource source);

        <T> T withNativeHandle(VideoSource source, LongFunction<T> action);
    }

    /** Access to an {@link EncodedVideoSource}'s runtime and native handle. */
    public interface EncodedSourceAccess {
        FfiRuntime runtime(EncodedVideoSource source);

        <T> T withNativeHandle(EncodedVideoSource source, LongFunction<T> action);
    }

    /** Access to a {@link Track}'s runtime, handle and stream cleanup hook. */
    public interface TrackAccess {
        FfiRuntime runtime(Track track);

        <T> T withNativeHandle(Track track, LongFunction<T> action);

        boolean registerStream(Track track, AutoCloseable stream);

        void unregisterStream(Track track, AutoCloseable stream);
    }

    /** Access to a {@link Participant}'s runtime, handle and owning room. */
    public interface ParticipantAccess {
        FfiRuntime runtime(Participant participant);

        <T> T withNativeHandle(Participant participant, LongFunction<T> action);

        Room room(Participant participant);
    }

    private static volatile SourceAccess sourceAccess;
    private static volatile EncodedSourceAccess encodedSourceAccess;
    private static volatile TrackAccess trackAccess;
    private static volatile ParticipantAccess participantAccess;

    private VideoInternals() {
    }

    public static void registerSourceAccess(SourceAccess access) {
        sourceAccess = Objects.requireNonNull(access, "access");
    }

    public static void registerEncodedSourceAccess(EncodedSourceAccess access) {
        encodedSourceAccess = Objects.requireNonNull(access, "access");
    }

    public static void registerTrackAccess(TrackAccess access) {
        trackAccess = Objects.requireNonNull(access, "access");
    }

    public static void registerParticipantAccess(ParticipantAccess access) {
        participantAccess = Objects.requireNonNull(access, "access");
    }

    public static FfiRuntime sourceRuntime(VideoSource source) {
        return requireSourceAccess().runtime(Objects.requireNonNull(source, "source"));
    }

    public static <T> T withSourceHandle(VideoSource source, LongFunction<T> action) {
        Objects.requireNonNull(action, "action");
        return requireSourceAccess().withNativeHandle(source, action);
    }

    public static FfiRuntime encodedSourceRuntime(EncodedVideoSource source) {
        return requireEncodedSourceAccess().runtime(Objects.requireNonNull(source, "source"));
    }

    public static <T> T withEncodedSourceHandle(
            EncodedVideoSource source, LongFunction<T> action) {
        Objects.requireNonNull(action, "action");
        return requireEncodedSourceAccess().withNativeHandle(source, action);
    }

    public static FfiRuntime trackRuntime(Track track) {
        return requireTrackAccess().runtime(Objects.requireNonNull(track, "track"));
    }

    public static <T> T withTrackHandle(Track track, LongFunction<T> action) {
        Objects.requireNonNull(action, "action");
        return requireTrackAccess().withNativeHandle(track, action);
    }

    public static boolean registerTrackStream(Track track, AutoCloseable stream) {
        return requireTrackAccess().registerStream(
                Objects.requireNonNull(track, "track"), Objects.requireNonNull(stream, "stream"));
    }

    public static void unregisterTrackStream(Track track, AutoCloseable stream) {
        requireTrackAccess().unregisterStream(
                Objects.requireNonNull(track, "track"), Objects.requireNonNull(stream, "stream"));
    }

    public static FfiRuntime participantRuntime(Participant participant) {
        return requireParticipantAccess().runtime(
                Objects.requireNonNull(participant, "participant"));
    }

    public static <T> T withParticipantHandle(Participant participant, LongFunction<T> action) {
        Objects.requireNonNull(action, "action");
        return requireParticipantAccess().withNativeHandle(participant, action);
    }

    public static Room participantRoom(Participant participant) {
        return requireParticipantAccess().room(Objects.requireNonNull(participant, "participant"));
    }

    private static SourceAccess requireSourceAccess() {
        SourceAccess access = sourceAccess;
        if (access == null) {
            throw new IllegalStateException("VideoSource internal access has not been registered");
        }
        return access;
    }

    private static EncodedSourceAccess requireEncodedSourceAccess() {
        EncodedSourceAccess access = encodedSourceAccess;
        if (access == null) {
            throw new IllegalStateException(
                    "EncodedVideoSource internal access has not been registered");
        }
        return access;
    }

    private static TrackAccess requireTrackAccess() {
        TrackAccess access = trackAccess;
        if (access == null) {
            throw new IllegalStateException("Track video internal access has not been registered");
        }
        return access;
    }

    private static ParticipantAccess requireParticipantAccess() {
        ParticipantAccess access = participantAccess;
        if (access == null) {
            throw new IllegalStateException(
                    "Participant video internal access has not been registered");
        }
        return access;
    }
}
