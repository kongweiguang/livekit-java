/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.room;

import io.github.kongweiguang.livekit.rtc.DisconnectReason;
import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.participant.ConnectionQuality;
import io.github.kongweiguang.livekit.rtc.participant.LocalParticipant;
import io.github.kongweiguang.livekit.rtc.participant.Participant;
import io.github.kongweiguang.livekit.rtc.participant.ParticipantKind;
import io.github.kongweiguang.livekit.rtc.participant.ParticipantSnapshot;
import io.github.kongweiguang.livekit.rtc.participant.ParticipantState;
import io.github.kongweiguang.livekit.rtc.participant.RemoteParticipant;
import io.github.kongweiguang.livekit.rtc.rpc.RpcHandler;
import io.github.kongweiguang.livekit.rtc.track.LocalTrackPublication;
import io.github.kongweiguang.livekit.rtc.track.RemoteTrackPublication;
import io.github.kongweiguang.livekit.rtc.track.Track;
import io.github.kongweiguang.livekit.rtc.track.TrackPublication;
import io.github.kongweiguang.livekit.rtc.track.TrackPublicationSnapshot;
import io.github.kongweiguang.livekit.rtc.track.TrackSnapshot;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import java.util.Map;
import java.util.function.LongFunction;

/**
 * Internal lifecycle bridge for public domain objects. Public classes register
 * access implementations from their static initializers so handle borrowing,
 * native cleanup and event-driven field updates never appear on the public API.
 */
public final class DomainInternals {

    private DomainInternals() {
    }

    public interface ParticipantAccess {
        FfiRuntime runtime(Participant participant);

        <T> T withNativeHandle(Participant participant, LongFunction<T> action);

        void closeNativeHandle(Participant participant);

        void updateMetadata(Participant participant, String metadata);

        void updateName(Participant participant, String name);

        void updateAttributes(Participant participant, Map<String, String> attributes);

        void updateState(Participant participant, ParticipantState state);

        void updateDisconnectReason(Participant participant, DisconnectReason reason);

        void updateConnectionQuality(Participant participant, ConnectionQuality quality);

        void applyInfo(Participant participant, ParticipantSnapshot snapshot);
    }

    public interface LocalParticipantAccess {
        long sessionGeneration(LocalParticipant participant);

        <T> T withNativeHandle(LocalParticipant participant, LongFunction<T> action);

        RpcHandler findRpcHandler(LocalParticipant participant, String methodName);

        void putPublication(LocalParticipant participant, LocalTrackPublication publication);

        LocalTrackPublication removePublication(LocalParticipant participant, String sid);

        LocalTrackPublication getPublication(LocalParticipant participant, String sid);
    }

    public interface RemoteParticipantAccess {
        void putPublication(RemoteParticipant participant, RemoteTrackPublication publication);

        RemoteTrackPublication removePublication(RemoteParticipant participant, String sid);

        RemoteTrackPublication getPublication(RemoteParticipant participant, String sid);
    }

    public interface TrackAccess {
        FfiRuntime runtime(Track track);

        <T> T withNativeHandle(Track track, LongFunction<T> action);

        void closeNativeHandle(Track track);

        void updateMuted(Track track, boolean muted);

        void updateSid(Track track, String sid);

        void applyInfo(Track track, TrackSnapshot snapshot);

        void attachRoom(Track track, Room room);

        void detachRoom(Track track);

        Room attachedRoom(Track track);

        AutoCloseable addRoomContextListener(Track track, Track.RoomContextListener listener);
    }

    public interface TrackPublicationAccess {
        FfiRuntime runtime(TrackPublication publication);

        <T> T withNativeHandle(TrackPublication publication, LongFunction<T> action);

        void closeNativeHandle(TrackPublication publication);

        void updateMuted(TrackPublication publication, boolean muted);

        void updateTrack(TrackPublication publication, Track track);

        void clearTrack(TrackPublication publication);

        void applyInfo(TrackPublication publication, TrackPublicationSnapshot snapshot);
    }

    public interface LocalTrackPublicationAccess {
        boolean completeFirstSubscription(LocalTrackPublication publication);

        void failFirstSubscription(LocalTrackPublication publication, Throwable error);

        boolean markPublishEventEmitted(LocalTrackPublication publication);

        boolean markSubscriptionEventEmitted(LocalTrackPublication publication);
    }

    public interface RemoteTrackPublicationAccess {
        void markSubscribed(RemoteTrackPublication publication);

        void markUnsubscribed(RemoteTrackPublication publication);
    }

    private static volatile ParticipantAccess participantAccess;
    private static volatile LocalParticipantAccess localParticipantAccess;
    private static volatile RemoteParticipantAccess remoteParticipantAccess;
    private static volatile TrackAccess trackAccess;
    private static volatile TrackPublicationAccess publicationAccess;
    private static volatile LocalTrackPublicationAccess localPublicationAccess;
    private static volatile RemoteTrackPublicationAccess remotePublicationAccess;

    public static void registerParticipantAccess(ParticipantAccess access) {
        participantAccess = java.util.Objects.requireNonNull(access, "access");
    }

    public static void registerLocalParticipantAccess(LocalParticipantAccess access) {
        localParticipantAccess = java.util.Objects.requireNonNull(access, "access");
    }

    public static void registerRemoteParticipantAccess(RemoteParticipantAccess access) {
        remoteParticipantAccess = java.util.Objects.requireNonNull(access, "access");
    }

    public static void registerTrackAccess(TrackAccess access) {
        trackAccess = java.util.Objects.requireNonNull(access, "access");
    }

    public static void registerPublicationAccess(TrackPublicationAccess access) {
        publicationAccess = java.util.Objects.requireNonNull(access, "access");
    }

    public static void registerLocalPublicationAccess(LocalTrackPublicationAccess access) {
        localPublicationAccess = java.util.Objects.requireNonNull(access, "access");
    }

    public static void registerRemotePublicationAccess(RemoteTrackPublicationAccess access) {
        remotePublicationAccess = java.util.Objects.requireNonNull(access, "access");
    }

    // Participant ------------------------------------------------------

    public static FfiRuntime participantRuntime(Participant participant) {
        return requireParticipant().runtime(participant);
    }

    public static <T> T withParticipantHandle(
            Participant participant, LongFunction<T> action) {
        return requireParticipant().withNativeHandle(participant, action);
    }

    public static void closeParticipantHandle(Participant participant) {
        requireParticipant().closeNativeHandle(participant);
    }

    public static void updateParticipantMetadata(Participant participant, String metadata) {
        requireParticipant().updateMetadata(participant, metadata);
    }

    public static void updateParticipantName(Participant participant, String name) {
        requireParticipant().updateName(participant, name);
    }

    public static void updateParticipantAttributes(
            Participant participant, Map<String, String> attributes) {
        requireParticipant().updateAttributes(participant, attributes);
    }

    public static void updateParticipantState(Participant participant, ParticipantState state) {
        requireParticipant().updateState(participant, state);
    }

    public static void updateParticipantDisconnectReason(
            Participant participant, DisconnectReason reason) {
        requireParticipant().updateDisconnectReason(participant, reason);
    }

    public static void updateParticipantConnectionQuality(
            Participant participant, ConnectionQuality quality) {
        requireParticipant().updateConnectionQuality(participant, quality);
    }

    public static void applyParticipantInfo(
            Participant participant, ParticipantSnapshot snapshot) {
        requireParticipant().applyInfo(participant, snapshot);
    }

    // LocalParticipant -------------------------------------------------

    public static long localParticipantGeneration(LocalParticipant participant) {
        return requireLocalParticipant().sessionGeneration(participant);
    }

    public static <T> T withLocalParticipantHandle(
            LocalParticipant participant, LongFunction<T> action) {
        return requireLocalParticipant().withNativeHandle(participant, action);
    }

    public static RpcHandler findRpcHandler(LocalParticipant participant, String methodName) {
        return requireLocalParticipant().findRpcHandler(participant, methodName);
    }

    public static void putLocalPublication(
            LocalParticipant participant, LocalTrackPublication publication) {
        requireLocalParticipant().putPublication(participant, publication);
    }

    public static LocalTrackPublication removeLocalPublication(
            LocalParticipant participant, String sid) {
        return requireLocalParticipant().removePublication(participant, sid);
    }

    public static LocalTrackPublication getLocalPublication(
            LocalParticipant participant, String sid) {
        return requireLocalParticipant().getPublication(participant, sid);
    }

    // RemoteParticipant ------------------------------------------------

    public static void putRemotePublication(
            RemoteParticipant participant, RemoteTrackPublication publication) {
        requireRemoteParticipant().putPublication(participant, publication);
    }

    public static RemoteTrackPublication removeRemotePublication(
            RemoteParticipant participant, String sid) {
        return requireRemoteParticipant().removePublication(participant, sid);
    }

    public static RemoteTrackPublication getRemotePublication(
            RemoteParticipant participant, String sid) {
        return requireRemoteParticipant().getPublication(participant, sid);
    }

    // Track ------------------------------------------------------------

    public static FfiRuntime trackRuntime(Track track) {
        return requireTrack().runtime(track);
    }

    public static <T> T withTrackHandle(Track track, LongFunction<T> action) {
        return requireTrack().withNativeHandle(track, action);
    }

    public static void closeTrackHandle(Track track) {
        requireTrack().closeNativeHandle(track);
    }

    public static void updateTrackMuted(Track track, boolean muted) {
        requireTrack().updateMuted(track, muted);
    }

    public static void updateTrackSid(Track track, String sid) {
        requireTrack().updateSid(track, sid);
    }

    public static void applyTrackInfo(Track track, TrackSnapshot snapshot) {
        requireTrack().applyInfo(track, snapshot);
    }

    public static void attachTrackToRoom(Track track, Room room) {
        requireTrack().attachRoom(track, room);
    }

    public static void detachTrackFromRoom(Track track) {
        requireTrack().detachRoom(track);
    }

    public static Room trackAttachedRoom(Track track) {
        return requireTrack().attachedRoom(track);
    }

    public static AutoCloseable addTrackRoomContextListener(
            Track track, Track.RoomContextListener listener) {
        return requireTrack().addRoomContextListener(track, listener);
    }

    // TrackPublication -------------------------------------------------

    public static FfiRuntime publicationRuntime(TrackPublication publication) {
        return requirePublication().runtime(publication);
    }

    public static <T> T withPublicationHandle(
            TrackPublication publication, LongFunction<T> action) {
        return requirePublication().withNativeHandle(publication, action);
    }

    public static void closePublicationHandle(TrackPublication publication) {
        requirePublication().closeNativeHandle(publication);
    }

    public static void updatePublicationMuted(TrackPublication publication, boolean muted) {
        requirePublication().updateMuted(publication, muted);
    }

    public static void updatePublicationTrack(TrackPublication publication, Track track) {
        requirePublication().updateTrack(publication, track);
    }

    public static void clearPublicationTrack(TrackPublication publication) {
        requirePublication().clearTrack(publication);
    }

    public static void applyPublicationInfo(
            TrackPublication publication, TrackPublicationSnapshot snapshot) {
        requirePublication().applyInfo(publication, snapshot);
    }

    public static boolean completeFirstSubscription(LocalTrackPublication publication) {
        return requireLocalPublication().completeFirstSubscription(publication);
    }

    public static void failFirstSubscription(
            LocalTrackPublication publication, Throwable error) {
        requireLocalPublication().failFirstSubscription(publication, error);
    }

    public static boolean markPublishEventEmitted(LocalTrackPublication publication) {
        return requireLocalPublication().markPublishEventEmitted(publication);
    }

    public static boolean markSubscriptionEventEmitted(LocalTrackPublication publication) {
        return requireLocalPublication().markSubscriptionEventEmitted(publication);
    }

    public static void markSubscribed(RemoteTrackPublication publication) {
        requireRemotePublication().markSubscribed(publication);
    }

    public static void markUnsubscribed(RemoteTrackPublication publication) {
        requireRemotePublication().markUnsubscribed(publication);
    }

    private static ParticipantAccess requireParticipant() {
        ParticipantAccess access = participantAccess;
        if (access == null) {
            throw new IllegalStateException("Participant internal access has not been registered");
        }
        return access;
    }

    private static LocalParticipantAccess requireLocalParticipant() {
        LocalParticipantAccess access = localParticipantAccess;
        if (access == null) {
            throw new IllegalStateException(
                    "LocalParticipant internal access has not been registered");
        }
        return access;
    }

    private static RemoteParticipantAccess requireRemoteParticipant() {
        RemoteParticipantAccess access = remoteParticipantAccess;
        if (access == null) {
            throw new IllegalStateException(
                    "RemoteParticipant internal access has not been registered");
        }
        return access;
    }

    private static TrackAccess requireTrack() {
        TrackAccess access = trackAccess;
        if (access == null) {
            throw new IllegalStateException("Track internal access has not been registered");
        }
        return access;
    }

    private static TrackPublicationAccess requirePublication() {
        TrackPublicationAccess access = publicationAccess;
        if (access == null) {
            throw new IllegalStateException(
                    "TrackPublication internal access has not been registered");
        }
        return access;
    }

    private static LocalTrackPublicationAccess requireLocalPublication() {
        LocalTrackPublicationAccess access = localPublicationAccess;
        if (access == null) {
            throw new IllegalStateException(
                    "LocalTrackPublication internal access has not been registered");
        }
        return access;
    }

    private static RemoteTrackPublicationAccess requireRemotePublication() {
        RemoteTrackPublicationAccess access = remotePublicationAccess;
        if (access == null) {
            throw new IllegalStateException(
                    "RemoteTrackPublication internal access has not been registered");
        }
        return access;
    }
}
