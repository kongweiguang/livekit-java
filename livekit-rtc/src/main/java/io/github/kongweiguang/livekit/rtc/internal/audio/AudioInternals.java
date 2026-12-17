/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.audio;

import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.audio.AudioSource;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import io.github.kongweiguang.livekit.rtc.participant.Participant;
import io.github.kongweiguang.livekit.rtc.track.Track;
import java.util.Objects;
import java.util.function.LongFunction;

/**
 * Internal bridge between the public audio package and root-domain types
 * ({@code AudioSource}, {@code Track}, {@code Participant}) without leaking
 * {@code internal.*} types into any public API signature.
 *
 * <p>Mirrors the {@code RoomInternals} resolver pattern: each root class
 * registers a small access implementation from its static initializer. Public
 * audio classes call these helpers for runtime access, handle borrowing and
 * internal lifecycle hooks.
 */
public final class AudioInternals {

    /** Access to an {@link AudioSource}'s runtime and owned native handle. */
    public interface SourceAccess {
        FfiRuntime runtime(AudioSource source);

        <T> T withNativeHandle(AudioSource source, LongFunction<T> action);
    }

    /** Access to a {@link Track}'s runtime, handle and stream cleanup hook. */
    public interface TrackAccess {
        FfiRuntime runtime(Track track);

        <T> T withNativeHandle(Track track, LongFunction<T> action);

        boolean registerStream(Track track, AutoCloseable stream);

        void unregisterStream(Track track, AutoCloseable stream);

        void executeProcessorTask(Track track, Runnable task);
    }

    /** Access to a {@link Participant}'s runtime, handle and owning room. */
    public interface ParticipantAccess {
        FfiRuntime runtime(Participant participant);

        <T> T withNativeHandle(Participant participant, LongFunction<T> action);

        Room room(Participant participant);
    }

    private static volatile SourceAccess sourceAccess;
    private static volatile TrackAccess trackAccess;
    private static volatile ParticipantAccess participantAccess;

    private AudioInternals() {
    }

    public static void registerSourceAccess(SourceAccess access) {
        sourceAccess = Objects.requireNonNull(access, "access");
    }

    public static void registerTrackAccess(TrackAccess access) {
        trackAccess = Objects.requireNonNull(access, "access");
    }

    public static void registerParticipantAccess(ParticipantAccess access) {
        participantAccess = Objects.requireNonNull(access, "access");
    }

    public static FfiRuntime sourceRuntime(AudioSource source) {
        return requireSourceAccess().runtime(Objects.requireNonNull(source, "source"));
    }

    public static <T> T withSourceHandle(AudioSource source, LongFunction<T> action) {
        Objects.requireNonNull(action, "action");
        return requireSourceAccess().withNativeHandle(source, action);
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

    public static void executeTrackProcessorTask(Track track, Runnable task) {
        requireTrackAccess().executeProcessorTask(
                Objects.requireNonNull(track, "track"), Objects.requireNonNull(task, "task"));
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
            throw new IllegalStateException("AudioSource internal access has not been registered");
        }
        return access;
    }

    private static TrackAccess requireTrackAccess() {
        TrackAccess access = trackAccess;
        if (access == null) {
            throw new IllegalStateException("Track audio internal access has not been registered");
        }
        return access;
    }

    private static ParticipantAccess requireParticipantAccess() {
        ParticipantAccess access = participantAccess;
        if (access == null) {
            throw new IllegalStateException(
                    "Participant audio internal access has not been registered");
        }
        return access;
    }
}
