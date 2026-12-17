/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.internal.room;

import io.github.kongweiguang.livekit.rtc.ConnectException;
import io.github.kongweiguang.livekit.rtc.ConnectionState;
import io.github.kongweiguang.livekit.rtc.DisconnectReason;
import io.github.kongweiguang.livekit.rtc.LiveKitException;
import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.data.DataPacket;
import io.github.kongweiguang.livekit.rtc.data.DataPacketKind;
import io.github.kongweiguang.livekit.rtc.data.DataPublishOptions;
import io.github.kongweiguang.livekit.rtc.data.DataTrackInfo;
import io.github.kongweiguang.livekit.rtc.data.LocalDataTrack;
import io.github.kongweiguang.livekit.rtc.data.RemoteDataTrack;
import io.github.kongweiguang.livekit.rtc.data.SipDTMF;
import io.github.kongweiguang.livekit.rtc.data.TranscriptionSegment;
import io.github.kongweiguang.livekit.rtc.e2ee.E2EEManager;
import io.github.kongweiguang.livekit.rtc.e2ee.EncryptionState;
import io.github.kongweiguang.livekit.rtc.internal.ffi.NativeBuffer;
import io.github.kongweiguang.livekit.rtc.internal.proto.ActiveSpeakersChanged;
import io.github.kongweiguang.livekit.rtc.internal.proto.AttributesEntry;
import io.github.kongweiguang.livekit.rtc.internal.proto.BufferInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.ByteStreamOpened;
import io.github.kongweiguang.livekit.rtc.internal.proto.ConnectCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.ConnectionQualityChanged;
import io.github.kongweiguang.livekit.rtc.internal.proto.ConnectionStateChanged;
import io.github.kongweiguang.livekit.rtc.internal.proto.DataTrackOptions;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedRemoteDataTrack;
import io.github.kongweiguang.livekit.rtc.internal.proto.PublishDataTrackCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.PublishDataTrackRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.DataPacketReceived;
import io.github.kongweiguang.livekit.rtc.internal.proto.DataTrackPublished;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.E2eeStateChanged;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.FfiResponse;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantEncryptionStatusChanged;
import io.github.kongweiguang.livekit.rtc.internal.proto.LocalTrackPublished;
import io.github.kongweiguang.livekit.rtc.internal.proto.LocalTrackRepublished;
import io.github.kongweiguang.livekit.rtc.internal.proto.LocalTrackSubscribed;
import io.github.kongweiguang.livekit.rtc.internal.proto.LocalDataTrackUnpublishRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.LocalTrackUnpublished;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedBuffer;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedParticipant;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedTrack;
import io.github.kongweiguang.livekit.rtc.internal.proto.OwnedTrackPublication;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantActive;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantAttributesChanged;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantConnected;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantDisconnected;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantInfo;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantMetadataChanged;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantNameChanged;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantPermissionChanged;
import io.github.kongweiguang.livekit.rtc.internal.proto.ParticipantsUpdated;
import io.github.kongweiguang.livekit.rtc.internal.proto.PublishDataCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.PublishDataRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.RpcMethodInvocationEvent;
import io.github.kongweiguang.livekit.rtc.internal.proto.RpcMethodInvocationResponseRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.PublishTrackCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.PublishTrackRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.SetLocalAttributesCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.SetLocalAttributesRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.SetLocalMetadataCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.SetLocalMetadataRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.SetLocalNameCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.SetLocalNameRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.SetTrackSubscriptionPermissionsRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.TextStreamOpened;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackMuted;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackPublished;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackSubscribed;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackSubscriptionFailed;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackUnmuted;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackUnpublished;
import io.github.kongweiguang.livekit.rtc.internal.proto.TrackUnsubscribed;
import io.github.kongweiguang.livekit.rtc.internal.proto.UnpublishTrackCallback;
import io.github.kongweiguang.livekit.rtc.internal.proto.UnpublishTrackRequest;
import io.github.kongweiguang.livekit.rtc.internal.proto.TranscriptionReceived;
import io.github.kongweiguang.livekit.rtc.internal.proto.UserPacket;
import io.github.kongweiguang.livekit.rtc.internal.runtime.FfiRuntime;
import io.github.kongweiguang.livekit.rtc.rpc.RpcError;
import io.github.kongweiguang.livekit.rtc.rpc.RpcHandler;
import io.github.kongweiguang.livekit.rtc.rpc.RpcInvocationData;
import io.github.kongweiguang.livekit.rtc.participant.ConnectionQuality;
import io.github.kongweiguang.livekit.rtc.participant.LocalParticipant;
import io.github.kongweiguang.livekit.rtc.participant.Participant;
import io.github.kongweiguang.livekit.rtc.participant.ParticipantSnapshot;
import io.github.kongweiguang.livekit.rtc.participant.ParticipantState;
import io.github.kongweiguang.livekit.rtc.participant.RemoteParticipant;
import io.github.kongweiguang.livekit.rtc.track.LocalTrack;
import io.github.kongweiguang.livekit.rtc.track.LocalTrackPublication;
import io.github.kongweiguang.livekit.rtc.track.ParticipantTrackPermission;
import io.github.kongweiguang.livekit.rtc.track.RemoteAudioTrack;
import io.github.kongweiguang.livekit.rtc.track.RemoteTrack;
import io.github.kongweiguang.livekit.rtc.track.RemoteTrackPublication;
import io.github.kongweiguang.livekit.rtc.track.RemoteVideoTrack;
import io.github.kongweiguang.livekit.rtc.track.Track;
import io.github.kongweiguang.livekit.rtc.track.TrackKind;
import io.github.kongweiguang.livekit.rtc.track.TrackPublication;
import io.github.kongweiguang.livekit.rtc.track.TrackPublicationSnapshot;
import io.github.kongweiguang.livekit.rtc.track.TrackPublishOptions;
import io.github.kongweiguang.livekit.rtc.track.TrackSnapshot;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.time.Duration;
import java.util.function.BiFunction;
import java.util.function.Function;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Room-scoped domain coordinator for participants, track publications, tracks,
 * and data packets.
 *
 * <p>All domain mutations, event listener notifications, and async callback
 * state transitions run on the room state machine's single serial lane. The
 * native ordering guarantees publish callbacks arrive before
 * {@code local_track_published} while {@code local_track_unpublished} arrives
 * before unpublish callbacks; both directions are nevertheless handled
 * idempotently so internal scheduling hops can never corrupt the publication
 * map, track attachment, SID re-keying, or subscription futures.
 */
public final class RoomDomain implements RoomEventSink {

    private static final Logger LOGGER = LoggerFactory.getLogger(RoomDomain.class);

    private final Room room;
    private final RoomSessionStateMachine state;
    private final RoomEventNotifier notifier;

    private final Map<String, RemoteParticipant> remoteParticipants = new LinkedHashMap<>();
    private final Map<String, RemoteDataTrack> dataTracks = new LinkedHashMap<>();
    private volatile Map<String, RemoteParticipant> remoteParticipantsView = Map.of();
    private volatile LocalParticipant localParticipant;
    private final Set<String> pendingLocalPublishedSids = new HashSet<>();
    private final Set<String> pendingLocalSubscribedSids = new HashSet<>();
    private final Set<String> abandonedLocalPublicationSids = new HashSet<>();
    private final RoomDataStreams dataStreams;
    private volatile long localParticipantHandleId;
    private volatile E2EEManager e2eeManager;

    public RoomDomain(Room room, RoomSessionStateMachine state, RoomEventNotifier notifier) {
        this.room = Objects.requireNonNull(room, "room");
        this.state = Objects.requireNonNull(state, "state");
        this.notifier = Objects.requireNonNull(notifier, "notifier");
        this.dataStreams = new RoomDataStreams(room, state, () -> localParticipant);
        this.e2eeManager = new E2EEManager(room, null);
    }

    /** Room-scoped E2EE manager view (disabled until configured). */
    public E2EEManager e2eeManager() {
        E2EEManager current = e2eeManager;
        return current != null ? current : new E2EEManager(room, null);
    }

    /** Room-scoped data stream / transcription / DTMF coordinator. */
    public RoomDataStreams dataStreams() {
        return dataStreams;
    }

    // ------------------------------------------------------------------
    // Public room views
    // ------------------------------------------------------------------

    public LocalParticipant localParticipant() {
        LocalParticipant current = localParticipant;
        if (current == null) {
            throw new IllegalStateException(
                    "cannot access local participant before connecting");
        }
        return current;
    }

    public Map<String, RemoteParticipant> remoteParticipants() {
        return remoteParticipantsView;
    }

    // ------------------------------------------------------------------
    // Connect snapshot and session teardown
    // ------------------------------------------------------------------

    @Override
    public boolean onConnectResult(RoomStateAccess roomState, ConnectCallback.Result result) {
        this.e2eeManager = new E2EEManager(room, roomState.options().encryption());
        LocalParticipant newLocal = null;
        List<RemoteParticipant> newRemotes = new ArrayList<>();
        OwnedParticipant localOwned = result.getLocalParticipant();
        long localHandle = localOwned.getHandle().getId();
        if (localHandle != 0L) {
            ParticipantSnapshot snapshot =
                    DomainProtoMapping.participantSnapshot(localOwned.getInfo());
            newLocal = new LocalParticipant(room, snapshot, localHandle);
        }
        for (int i = 0; i < result.getParticipantsCount(); i++) {
            ConnectCallback.ParticipantWithTracks participantWithTracks =
                    result.getParticipants(i);
            OwnedParticipant owned = participantWithTracks.getParticipant();
            long participantHandle = owned.getHandle().getId();
            if (participantHandle == 0L) {
                continue;
            }
            ParticipantSnapshot snapshot =
                    DomainProtoMapping.participantSnapshot(owned.getInfo());
            RemoteParticipant remote = new RemoteParticipant(room, snapshot, participantHandle);
            for (int j = 0; j < participantWithTracks.getPublicationsCount(); j++) {
                OwnedTrackPublication ownedPublication =
                        participantWithTracks.getPublications(j);
                long publicationHandle = ownedPublication.getHandle().getId();
                if (publicationHandle == 0L) {
                    continue;
                }
                TrackPublicationSnapshot publicationSnapshot =
                        DomainProtoMapping.publicationSnapshot(ownedPublication.getInfo());
                DomainInternals.putRemotePublication(remote,
                        new RemoteTrackPublication(
                                room, publicationSnapshot, publicationHandle));
            }
            newRemotes.add(remote);
        }

        this.localParticipant = newLocal;
        this.localParticipantHandleId = localHandle;
        if (localHandle != 0L) {
            try {
                long sessionGeneration = roomState.generation();
                AutoCloseable rpcRegistration = state.runtime().registerRpcInvocationListener(
                        localHandle,
                        event -> state.executeOnLane(
                                () -> handleRpcInvocation(event, sessionGeneration)));
                state.resources().register(rpcRegistration);
            } catch (RuntimeException e) {
                LOGGER.warn("Failed to register RPC invocation listener for local handle {}",
                        localHandle, e);
            }
        }
        for (RemoteParticipant remote : newRemotes) {
            RemoteParticipant existing = remoteParticipants.get(remote.identity());
            if (existing != null) {
                LOGGER.warn("Ignoring duplicate initial remote participant {}",
                        remote.identity());
                closeParticipantHandles(remote);
                continue;
            }
            remoteParticipants.put(remote.identity(), remote);
        }
        refreshRemoteView();
        return true;
    }

    @Override
    public void onSessionClosed(RoomStateAccess roomState, DisconnectReason reason) {
        LocalParticipant currentLocal = this.localParticipant;
        if (currentLocal != null) {
            closeParticipantHandles(currentLocal);
        }
        for (RemoteParticipant remote : new ArrayList<>(remoteParticipants.values())) {
            closeParticipantHandles(remote);
        }
        remoteParticipants.clear();
        refreshRemoteView();
        for (RemoteDataTrack track : new ArrayList<>(dataTracks.values())) {
            closeQuietly(track::close);
        }
        dataTracks.clear();
        this.localParticipant = null;
        this.localParticipantHandleId = 0L;
        this.e2eeManager = new E2EEManager(room, null);
        pendingLocalPublishedSids.clear();
        pendingLocalSubscribedSids.clear();
        abandonedLocalPublicationSids.clear();
    }

    // ------------------------------------------------------------------
    // Participant events
    // ------------------------------------------------------------------

    @Override
    public boolean onParticipantConnected(RoomStateAccess roomState, ParticipantConnected event) {
        OwnedParticipant owned = event.getInfo();
        long handleId = owned.getHandle().getId();
        if (handleId == 0L) {
            return false;
        }
        ParticipantSnapshot snapshot = DomainProtoMapping.participantSnapshot(owned.getInfo());
        if (remoteParticipants.containsKey(snapshot.identity())) {
            LOGGER.warn("Ignoring duplicate participant_connected for identity {}",
                    snapshot.identity());
            return false;
        }
        RemoteParticipant participant = new RemoteParticipant(room, snapshot, handleId);
        remoteParticipants.put(snapshot.identity(), participant);
        refreshRemoteView();
        notifier.participantConnected(participant);
        return true;
    }

    @Override
    public boolean onParticipantDisconnected(
            RoomStateAccess roomState, ParticipantDisconnected event) {
        String identity = event.getParticipantIdentity();
        RemoteParticipant participant = remoteParticipants.remove(identity);
        if (participant == null) {
            LOGGER.debug("participant_disconnected for untracked identity {}", identity);
            return true;
        }
        DomainInternals.updateParticipantDisconnectReason(
                participant, RoomProtoMapping.disconnectReason(event.getDisconnectReason()));
        for (RemoteTrackPublication publication : participant.trackPublications().values()) {
            DomainInternals.markUnsubscribed(publication);
        }
        refreshRemoteView();
        closeParticipantHandles(participant);
        cleanupRemoteDataTracksForPublisher(identity);
        notifier.participantDisconnected(participant);
        return true;
    }

    private void cleanupRemoteDataTracksForPublisher(String identity) {
        if (identity == null || identity.isEmpty()) {
            return;
        }
        List<String> unpublished = new ArrayList<>();
        for (RemoteDataTrack track : new ArrayList<>(dataTracks.values())) {
            if (identity.equals(track.publisherIdentity())
                    && dataTracks.remove(track.info().sid(), track)) {
                closeQuietly(track::close);
                unpublished.add(track.info().sid());
            }
        }
        for (String sid : unpublished) {
            notifier.dataTrackUnpublished(sid);
        }
    }

    @Override
    public boolean onParticipantActive(RoomStateAccess roomState, ParticipantActive event) {
        RemoteParticipant participant = remoteParticipants.get(event.getParticipantIdentity());
        if (participant == null) {
            LOGGER.debug("participant_active for untracked identity {}",
                    event.getParticipantIdentity());
            return true;
        }
        DomainInternals.updateParticipantState(participant, ParticipantState.ACTIVE);
        notifier.participantActive(participant);
        return true;
    }

    // ------------------------------------------------------------------
    // Local publication events and callbacks
    // ------------------------------------------------------------------

    @Override
    public boolean onLocalTrackPublished(RoomStateAccess roomState, LocalTrackPublished event) {
        String sid = event.getTrackSid();
        if (abandonedLocalPublicationSids.contains(sid)) {
            return true;
        }
        LocalParticipant local = localParticipant;
        LocalTrackPublication publication = local == null
                ? null : DomainInternals.getLocalPublication(local, sid);
        if (publication == null) {
            pendingLocalPublishedSids.add(sid);
            return true;
        }
        handleLocalTrackPublished(publication);
        return true;
    }

    @Override
    public boolean onLocalTrackUnpublished(RoomStateAccess roomState, LocalTrackUnpublished event) {
        String sid = event.getPublicationSid();
        abandonedLocalPublicationSids.remove(sid);
        pendingLocalPublishedSids.remove(sid);
        pendingLocalSubscribedSids.remove(sid);
        retireLocalPublication(sid);
        return true;
    }

    @Override
    public boolean onLocalTrackRepublished(
            RoomStateAccess roomState, LocalTrackRepublished event) {
        String previousSid = event.getPreviousSid();
        LocalParticipant local = localParticipant;
        if (local == null) {
            return true;
        }
        LocalTrackPublication publication = DomainInternals.removeLocalPublication(local, previousSid);
        if (publication == null) {
            LOGGER.debug("local_track_republished for untracked publication sid {}", previousSid);
            return true;
        }
        TrackPublicationSnapshot snapshot =
                DomainProtoMapping.publicationSnapshot(event.getInfo());
        DomainInternals.applyPublicationInfo(publication, snapshot);
        DomainInternals.putLocalPublication(local, publication);
        LocalTrack track = publication.track();
        if (track != null) {
            DomainInternals.updateTrackSid(track, publication.sid());
            DomainInternals.attachTrackToRoom(track, room);
        }
        notifier.localTrackRepublished(publication, previousSid);
        return true;
    }

    @Override
    public boolean onLocalTrackSubscribed(RoomStateAccess roomState, LocalTrackSubscribed event) {
        String sid = event.getTrackSid();
        if (abandonedLocalPublicationSids.contains(sid)) {
            return true;
        }
        LocalParticipant local = localParticipant;
        LocalTrackPublication publication = local == null
                ? null : DomainInternals.getLocalPublication(local, sid);
        if (publication == null) {
            pendingLocalSubscribedSids.add(sid);
            return true;
        }
        handleLocalTrackSubscribed(publication);
        return true;
    }

    private void handleLocalTrackPublished(LocalTrackPublication publication) {
        LocalTrack track = publication.track();
        if (track != null) {
            DomainInternals.attachTrackToRoom(track, room);
        }
        if (DomainInternals.markPublishEventEmitted(publication)) {
            notifier.localTrackPublished(publication, track);
        }
    }

    private void handleLocalTrackSubscribed(LocalTrackPublication publication) {
        DomainInternals.completeFirstSubscription(publication);
        if (DomainInternals.markSubscriptionEventEmitted(publication)) {
            notifier.localTrackSubscribed(publication.track());
        }
    }

    private boolean retireLocalPublication(String sid) {
        LocalParticipant local = localParticipant;
        if (local == null) {
            return false;
        }
        LocalTrackPublication publication = DomainInternals.removeLocalPublication(local, sid);
        if (publication == null) {
            LOGGER.debug("local_track_unpublished for untracked publication sid {}", sid);
            return false;
        }
        pendingLocalPublishedSids.remove(sid);
        pendingLocalSubscribedSids.remove(sid);
        LocalTrack track = publication.track();
        if (track != null) {
            DomainInternals.detachTrackFromRoom(track);
        }
        DomainInternals.failFirstSubscription(
                publication, new LiveKitException("Track was unpublished before subscription"));
        if (track != null) {
            closeQuietly(() -> DomainInternals.closeTrackHandle(track));
        }
        closeQuietly(() -> DomainInternals.closePublicationHandle(publication));
        notifier.localTrackUnpublished(publication);
        return true;
    }

    // ------------------------------------------------------------------
    // Remote publication and track events
    // ------------------------------------------------------------------

    @Override
    public boolean onTrackPublished(RoomStateAccess roomState, TrackPublished event) {
        String identity = event.getParticipantIdentity();
        RemoteParticipant participant = remoteParticipants.get(identity);
        if (participant == null) {
            LOGGER.debug("track_published for untracked participant {}", identity);
            return false;
        }
        OwnedTrackPublication owned = event.getPublication();
        long handleId = owned.getHandle().getId();
        if (handleId == 0L) {
            return false;
        }
        TrackPublicationSnapshot snapshot = DomainProtoMapping.publicationSnapshot(owned.getInfo());
        RemoteTrackPublication publication = new RemoteTrackPublication(room, snapshot, handleId);
        RemoteTrackPublication existing =
                DomainInternals.getRemotePublication(participant, publication.sid());
        if (existing != null) {
            closePublicationHandles(existing);
        }
        DomainInternals.putRemotePublication(participant, publication);
        notifier.trackPublished(publication, participant);
        return true;
    }

    @Override
    public boolean onTrackUnpublished(RoomStateAccess roomState, TrackUnpublished event) {
        String identity = event.getParticipantIdentity();
        String sid = event.getPublicationSid();
        RemoteParticipant participant = remoteParticipants.get(identity);
        if (participant == null) {
            LOGGER.debug("track_unpublished for untracked participant {}", identity);
            return true;
        }
        RemoteTrackPublication publication =
                DomainInternals.getRemotePublication(participant, sid);
        if (publication == null) {
            LOGGER.debug("track_unpublished for untracked publication sid {}", sid);
            return true;
        }
        DomainInternals.markUnsubscribed(publication);
        // Release native handles before removing the publication from the
        // participant's visible map so observers never see a removed
        // publication whose native handles are still pending cleanup.
        closePublicationHandles(publication);
        DomainInternals.removeRemotePublication(participant, sid);
        notifier.trackUnpublished(publication, participant);
        return true;
    }

    @Override
    public boolean onTrackSubscribed(RoomStateAccess roomState, TrackSubscribed event) {
        String identity = event.getParticipantIdentity();
        RemoteParticipant participant = remoteParticipants.get(identity);
        OwnedTrack owned = event.getTrack();
        long handleId = owned.getHandle().getId();
        TrackSnapshot snapshot = DomainProtoMapping.trackSnapshot(owned.getInfo());
        if (participant == null) {
            LOGGER.debug("track_subscribed for untracked participant {}", identity);
            return false;
        }
        RemoteTrackPublication publication =
                DomainInternals.getRemotePublication(participant, snapshot.sid());
        if (publication == null) {
            LOGGER.debug("track_subscribed for untracked publication sid {}", snapshot.sid());
            return false;
        }
        if (handleId == 0L || snapshot.kind() == TrackKind.UNKNOWN) {
            return false;
        }
        RemoteTrack track = snapshot.kind() == TrackKind.AUDIO
                ? new RemoteAudioTrack(room, snapshot, handleId)
                : new RemoteVideoTrack(room, snapshot, handleId);
        RemoteTrack previous = publication.track();
        if (previous != null) {
            DomainInternals.detachTrackFromRoom(previous);
            closeQuietly(() -> DomainInternals.closeTrackHandle(previous));
        }
        DomainInternals.updatePublicationTrack(publication, track);
        DomainInternals.markSubscribed(publication);
        DomainInternals.attachTrackToRoom(track, room);
        notifier.trackSubscribed(track, publication, participant);
        return true;
    }

    @Override
    public boolean onTrackUnsubscribed(RoomStateAccess roomState, TrackUnsubscribed event) {
        String identity = event.getParticipantIdentity();
        String sid = event.getTrackSid();
        RemoteParticipant participant = remoteParticipants.get(identity);
        RemoteTrackPublication publication = participant == null
                ? null
                : DomainInternals.getRemotePublication(participant, sid);
        if (participant == null || publication == null) {
            LOGGER.debug("track_unsubscribed for untracked participant {} or publication {}",
                    identity, sid);
            return true;
        }
        RemoteTrack track = publication.track();
        DomainInternals.clearPublicationTrack(publication);
        DomainInternals.markUnsubscribed(publication);
        if (track == null) {
            return true;
        }
        DomainInternals.detachTrackFromRoom(track);
        closeQuietly(() -> DomainInternals.closeTrackHandle(track));
        notifier.trackUnsubscribed(track, publication, participant);
        return true;
    }

    @Override
    public boolean onTrackSubscriptionFailed(
            RoomStateAccess roomState, TrackSubscriptionFailed event) {
        RemoteParticipant participant = remoteParticipants.get(event.getParticipantIdentity());
        if (participant != null) {
            notifier.trackSubscriptionFailed(
                    participant, event.getTrackSid(), event.getError());
        } else {
            LOGGER.debug("track_subscription_failed for untracked participant {}",
                    event.getParticipantIdentity());
        }
        return true;
    }

    @Override
    public boolean onTrackMuted(RoomStateAccess roomState, TrackMuted event) {
        applyTrackMuted(event.getParticipantIdentity(), event.getTrackSid(), true);
        return true;
    }

    @Override
    public boolean onTrackUnmuted(RoomStateAccess roomState, TrackUnmuted event) {
        applyTrackMuted(event.getParticipantIdentity(), event.getTrackSid(), false);
        return true;
    }

    private void applyTrackMuted(String identity, String trackSid, boolean muted) {
        Participant participant = retrieveParticipant(identity);
        TrackPublication publication =
                participant == null ? null : findPublication(participant, trackSid);
        if (participant == null || publication == null) {
            LOGGER.debug("track mute event for untracked participant {} or publication {}",
                    identity, trackSid);
            return;
        }
        DomainInternals.updatePublicationMuted(publication, muted);
        Track track = publication.track();
        if (track != null) {
            DomainInternals.updateTrackMuted(track, muted);
        }
        if (muted) {
            notifier.trackMuted(participant, publication);
        } else {
            notifier.trackUnmuted(participant, publication);
        }
    }

    // ------------------------------------------------------------------
    // Participant property/quality/speaker events
    // ------------------------------------------------------------------

    @Override
    public boolean onActiveSpeakersChanged(
            RoomStateAccess roomState, ActiveSpeakersChanged event) {
        List<Participant> speakers = new ArrayList<>(event.getParticipantIdentitiesCount());
        for (String identity : event.getParticipantIdentitiesList()) {
            Participant participant = retrieveParticipant(identity);
            if (participant != null) {
                speakers.add(participant);
            } else {
                LOGGER.debug("active_speakers_changed for untracked identity {}", identity);
            }
        }
        notifier.activeSpeakersChanged(List.copyOf(speakers));
        return true;
    }

    @Override
    public boolean onParticipantMetadataChanged(
            RoomStateAccess roomState, ParticipantMetadataChanged event) {
        Participant participant = retrieveParticipant(event.getParticipantIdentity());
        if (participant == null) {
            LOGGER.debug("participant_metadata_changed for untracked identity {}",
                    event.getParticipantIdentity());
            return true;
        }
        String oldMetadata = participant.metadata();
        String newMetadata = event.getMetadata();
        DomainInternals.updateParticipantMetadata(participant, newMetadata);
        notifier.participantMetadataChanged(participant, oldMetadata, newMetadata);
        return true;
    }

    @Override
    public boolean onParticipantNameChanged(
            RoomStateAccess roomState, ParticipantNameChanged event) {
        Participant participant = retrieveParticipant(event.getParticipantIdentity());
        if (participant == null) {
            LOGGER.debug("participant_name_changed for untracked identity {}",
                    event.getParticipantIdentity());
            return true;
        }
        String oldName = participant.name();
        String newName = event.getName();
        DomainInternals.updateParticipantName(participant, newName);
        notifier.participantNameChanged(participant, oldName, newName);
        return true;
    }

    @Override
    public boolean onParticipantAttributesChanged(
            RoomStateAccess roomState, ParticipantAttributesChanged event) {
        Participant participant = retrieveParticipant(event.getParticipantIdentity());
        if (participant == null) {
            LOGGER.debug("participant_attributes_changed for untracked identity {}",
                    event.getParticipantIdentity());
            return true;
        }
        Map<String, String> full = new LinkedHashMap<>();
        for (AttributesEntry entry : event.getAttributesList()) {
            full.put(entry.getKey(), entry.getValue());
        }
        Map<String, String> changed = new LinkedHashMap<>();
        for (AttributesEntry entry : event.getChangedAttributesList()) {
            changed.put(entry.getKey(), entry.getValue());
        }
        DomainInternals.updateParticipantAttributes(participant, full);
        notifier.participantAttributesChanged(
                participant, Collections.unmodifiableMap(changed));
        return true;
    }

    @Override
    public boolean onParticipantPermissionChanged(
            RoomStateAccess roomState, ParticipantPermissionChanged event) {
        Participant participant = retrieveParticipant(event.getParticipantIdentity());
        if (participant == null) {
            LOGGER.debug("participant_permission_changed for untracked identity {}",
                    event.getParticipantIdentity());
            return true;
        }
        notifier.participantPermissionsChanged(participant);
        return true;
    }

    @Override
    public boolean onDataTrackPublished(RoomStateAccess roomState, DataTrackPublished event) {
        OwnedRemoteDataTrack owned = event.getTrack();
        long handleId = owned.getHandle().getId();
        if (handleId == 0L) {
            return true;
        }
        DataTrackInfo info = DomainProtoMapping.dataTrackInfo(owned.getInfo());
        RemoteDataTrack track;
        try {
            track = new RemoteDataTrack(
                    room, handleId, info, owned.getPublisherIdentity());
        } catch (Throwable t) {
            LOGGER.warn("Failed to adopt remote data track handle {}", handleId, t);
            state.runtime().dropHandle(handleId);
            return true;
        }
        RemoteDataTrack previous = dataTracks.put(info.sid(), track);
        if (previous != null && previous != track) {
            closeQuietly(previous::close);
        }
        notifier.dataTrackPublished(track);
        return true;
    }

    @Override
    public boolean onDataTrackUnpublished(
            RoomStateAccess roomState, io.github.kongweiguang.livekit.rtc.internal.proto
                    .DataTrackUnpublished event) {
        String sid = event.getSid();
        RemoteDataTrack track = dataTracks.remove(sid);
        if (track == null) {
            // Participant-disconnect cleanup may already have removed and
            // notified this data track; never emit a duplicate event.
            LOGGER.debug("data_track_unpublished for untracked sid {}", sid);
            return true;
        }
        closeQuietly(track::close);
        notifier.dataTrackUnpublished(sid);
        return true;
    }

    @Override
    public boolean onE2eeStateChanged(RoomStateAccess roomState, E2eeStateChanged event) {
        Participant participant = retrieveParticipant(event.getParticipantIdentity());
        EncryptionState state = DomainProtoMapping.encryptionState(event.getState());
        notifier.e2eeStateChanged(participant, state);
        return true;
    }

    @Override
    public boolean onParticipantEncryptionStatusChanged(
            RoomStateAccess roomState, ParticipantEncryptionStatusChanged event) {
        Participant participant = retrieveParticipant(event.getParticipantIdentity());
        notifier.participantEncryptionStatusChanged(participant, event.getIsEncrypted());
        return true;
    }

    @Override
    public boolean onConnectionQualityChanged(
            RoomStateAccess roomState, ConnectionQualityChanged event) {
        Participant participant = retrieveParticipant(event.getParticipantIdentity());
        if (participant == null) {
            LOGGER.debug("connection_quality_changed for untracked identity {}",
                    event.getParticipantIdentity());
            return true;
        }
        ConnectionQuality quality = DomainProtoMapping.connectionQuality(event.getQuality());
        DomainInternals.updateParticipantConnectionQuality(participant, quality);
        notifier.connectionQualityChanged(participant, quality);
        return true;
    }

    @Override
    public boolean onParticipantsUpdated(RoomStateAccess roomState, ParticipantsUpdated event) {
        for (ParticipantInfo info : event.getParticipantsList()) {
            Participant participant = retrieveParticipant(info.getIdentity());
            if (participant != null) {
                DomainInternals.applyParticipantInfo(
                        participant, DomainProtoMapping.participantSnapshot(info));
            }
        }
        return true;
    }

    @Override
    public boolean onConnectionStateChanged(
            RoomStateAccess roomState, ConnectionStateChanged event) {
        if (RoomProtoMapping.connectionState(event.getState())
                == ConnectionState.DISCONNECTED) {
            for (RemoteParticipant participant : remoteParticipants.values()) {
                for (RemoteTrackPublication publication : participant.trackPublications().values()) {
                    DomainInternals.markUnsubscribed(publication);
                }
            }
        }
        return true;
    }

    // ------------------------------------------------------------------
    // Data packets
    // ------------------------------------------------------------------

    @Override
    public boolean onDataPacketReceived(RoomStateAccess roomState, DataPacketReceived event) {
        if (!event.hasUser()) {
            if (event.hasSipDtmf()) {
                var dtmf = event.getSipDtmf();
                String identity = event.getParticipantIdentity();
                RemoteParticipant sender = identity == null || identity.isEmpty()
                        ? null : remoteParticipants.get(identity);
                notifier.sipDtmfReceived(new SipDTMF(dtmf.getCode(),
                        dtmf.hasDigit() ? dtmf.getDigit() : "", sender));
            }
            return true;
        }
        UserPacket user = event.getUser();
        OwnedBuffer owned = user.getData();
        long handleId = owned.getHandle().getId();
        try {
            BufferInfo info = owned.getData();
            long dataPtr = info.getDataPtr();
            long dataLen = info.getDataLen();
            if (dataLen < 0L || dataLen > Integer.MAX_VALUE) {
                LOGGER.warn("Ignoring data_packet_received with out-of-range length {}", dataLen);
                return true;
            }
            byte[] payload = roomState.runtime().readMemory(dataPtr, (int) dataLen);
            DataPacketKind kind = DomainProtoMapping.dataPacketKind(event.getKind());
            String identity = event.getParticipantIdentity();
            RemoteParticipant sender = identity == null || identity.isEmpty()
                    ? null
                    : remoteParticipants.get(identity);
            String topic = user.hasTopic() ? user.getTopic() : null;
            notifier.dataReceived(new DataPacket(payload, kind, sender, topic));
        } catch (Throwable t) {
            LOGGER.warn("Failed to process incoming data packet", t);
        } finally {
            if (handleId != 0L) {
                roomState.runtime().dropHandle(handleId);
            }
        }
        return true;
    }

    @Override
    public boolean onTranscriptionReceived(
            RoomStateAccess roomState, TranscriptionReceived event) {
        List<TranscriptionSegment> segments = new ArrayList<>();
        for (io.github.kongweiguang.livekit.rtc.internal.proto.TranscriptionSegment segment
                : event.getSegmentsList()) {
            segments.add(new TranscriptionSegment(
                    segment.getId(),
                    segment.getText(),
                    segment.getStartTime(),
                    segment.getEndTime(),
                    segment.getFinal(),
                    segment.getLanguage()));
        }
        String identity = event.hasParticipantIdentity()
                ? event.getParticipantIdentity() : "";
        Participant participant = retrieveParticipant(identity);
        TrackPublication publication = null;
        if (participant != null && event.hasTrackSid()) {
            publication = findPublication(participant, event.getTrackSid());
        }
        notifier.transcriptionReceived(List.copyOf(segments), participant, publication);
        return true;
    }

    @Override
    public boolean onTextStreamOpened(RoomStateAccess roomState, TextStreamOpened event) {
        return dataStreams.onTextStreamOpened(roomState, event);
    }

    @Override
    public boolean onByteStreamOpened(RoomStateAccess roomState, ByteStreamOpened event) {
        return dataStreams.onByteStreamOpened(roomState, event);
    }

    // ------------------------------------------------------------------
    // Incoming RPC invocations
    // ------------------------------------------------------------------

    private void handleRpcInvocation(FfiEvent event, long sessionGeneration) {
        if (event == null || !event.hasRpcMethodInvocation()) {
            return;
        }
        RpcMethodInvocationEvent invocation = event.getRpcMethodInvocation();
        LocalParticipant local = localParticipant;
        if (local == null || !state.isConnected()
                || state.generation() != sessionGeneration
                || invocation.getLocalParticipantHandle() != localParticipantHandleId) {
            return;
        }
        long invocationId = invocation.getInvocationId();
        RpcHandler handler = DomainInternals.findRpcHandler(local, invocation.getMethod());
        if (handler == null) {
            sendRpcResponse(invocationId, null, RpcError.builtIn(
                    RpcError.ErrorCode.UNSUPPORTED_METHOD));
            return;
        }
        RpcInvocationData data = new RpcInvocationData(
                invocation.getRequestId(),
                invocation.getCallerIdentity(),
                invocation.getPayload(),
                Duration.ofMillis(Integer.toUnsignedLong(invocation.getResponseTimeoutMs())));
        long generation = state.generation();
        RpcTaskState task = new RpcTaskState();
        AutoCloseable registration = state.resources().register(task);
        state.runtime().runOnApplicationExecutor(() -> {
            if (task.cancelled.get()) {
                closeQuietly(registration);
                return;
            }
            CompletableFuture<String> result;
            try {
                result = handler.handle(data);
                if (result == null) {
                    result = CompletableFuture.failedFuture(
                            new LiveKitException("RPC handler returned null future"));
                }
            } catch (Throwable t) {
                if (!task.cancelled.get() && isRpcSessionActive(generation)) {
                    RpcError error = t instanceof RpcError rpcError
                            ? rpcError : RpcError.builtIn(
                                    RpcError.ErrorCode.APPLICATION_ERROR);
                    sendRpcResponse(invocationId, null, error);
                }
                closeQuietly(registration);
                return;
            }
            result.whenComplete((payload, error) -> {
                try {
                    if (task.cancelled.get() || !isRpcSessionActive(generation)) {
                        return;
                    }
                    if (error != null) {
                        Throwable cause = unwrap(error);
                        RpcError rpcError = cause instanceof RpcError re
                                ? re : RpcError.builtIn(
                                        RpcError.ErrorCode.APPLICATION_ERROR);
                        sendRpcResponse(invocationId, null, rpcError);
                    } else {
                        sendRpcResponse(invocationId, payload, null);
                    }
                } catch (Throwable t) {
                    LOGGER.warn("Failed to complete RPC invocation response", t);
                } finally {
                    closeQuietly(registration);
                }
            });
        });
    }

    private boolean isRpcSessionActive(long generation) {
        return state.generation() == generation
                && state.isConnected()
                && localParticipant != null;
    }

    private void sendRpcResponse(long invocationId, String payload, RpcError error) {
        LocalParticipant local = localParticipant;
        if (local == null) {
            return;
        }
        FfiRuntime runtime = state.runtime();
        try {
            DomainInternals.withLocalParticipantHandle(local, localHandle -> {
                RpcMethodInvocationResponseRequest.Builder builder =
                        RpcMethodInvocationResponseRequest.newBuilder()
                                .setLocalParticipantHandle(localHandle)
                                .setInvocationId(invocationId);
                if (payload != null) {
                    builder.setPayload(payload);
                }
                if (error != null) {
                    io.github.kongweiguang.livekit.rtc.internal.proto.RpcError.Builder protoError =
                            io.github.kongweiguang.livekit.rtc.internal.proto.RpcError.newBuilder()
                                    .setCode(error.code())
                                    .setMessage(error.message());
                    if (error.data() != null) {
                        protoError.setData(error.data());
                    }
                    builder.setError(protoError.buildPartial());
                }
                FfiResponse response = runtime.sendRequest(FfiRequest.newBuilder()
                        .setRpcMethodInvocationResponse(builder.buildPartial())
                        .buildPartial());
                if (response.hasRpcMethodInvocationResponse()
                        && response.getRpcMethodInvocationResponse().hasError()
                        && !response.getRpcMethodInvocationResponse().getError().isEmpty()) {
                    LOGGER.warn("Error sending RPC invocation response: {}",
                            response.getRpcMethodInvocationResponse().getError());
                }
                return null;
            });
        } catch (Throwable t) {
            LOGGER.warn("Failed to send RPC invocation response for invocation {}",
                    invocationId, t);
        }
    }

    private static final class RpcTaskState implements AutoCloseable {

        private final AtomicBoolean cancelled = new AtomicBoolean();

        @Override
        public void close() {
            cancelled.set(true);
        }
    }

    // ------------------------------------------------------------------
    // Local participant operations
    // ------------------------------------------------------------------

    public CompletableFuture<LocalTrackPublication> publishTrack(
            LocalParticipant origin, LocalTrack track, TrackPublishOptions options) {
        LocalParticipant local = origin;
        if (local == null || localParticipant != local) {
            return CompletableFuture.failedFuture(
                    new LiveKitException("Local participant belongs to an expired room session"));
        }
        if (!state.isConnected()) {
            return CompletableFuture.failedFuture(new LiveKitException("Room is not connected"));
        }
        long generation = state.generation();
        FfiRuntime runtime = state.runtime();
        CompletableFuture<LocalTrackPublication> caller = new CompletableFuture<>();
        try {
            DomainInternals.withLocalParticipantHandle(local, localHandle ->
                    DomainInternals.withTrackHandle(track, trackHandle -> {
                        state.sendOrderedRequest(
                                asyncId -> FfiRequest.newBuilder()
                                        .setPublishTrack(PublishTrackRequest.newBuilder()
                                                .setLocalParticipantHandle(localHandle)
                                                .setTrackHandle(trackHandle)
                                                .setOptions(DomainProtoMapping.toProto(options))
                                                .setRequestAsyncId(asyncId)
                                                .buildPartial())
                                        .buildPartial(),
                                FfiEvent.MessageCase.PUBLISH_TRACK,
                                response -> response.getPublishTrack().getAsyncId(),
                                (event, error) -> completePublishTrack(
                                        caller, generation, local, track, event, error));
                        return null;
                    }));
        } catch (Throwable t) {
            return CompletableFuture.failedFuture(new LiveKitException(
                    "Failed to publish track: " + messageOf(t), t));
        }
        return caller;
    }

    private void completePublishTrack(
            CompletableFuture<LocalTrackPublication> caller,
            long generation,
            LocalParticipant local,
            LocalTrack track,
            FfiEvent event,
            Throwable error) {
        if (error != null) {
            if (event != null) {
                state.runtime().dropOwnedHandles(event);
            }
            if (!caller.isCancelled()) {
                Throwable cause = unwrap(error);
                state.completeOffLaneExceptionally(caller, new LiveKitException(
                        "Failed to publish track: " + messageOf(cause), cause));
            }
            return;
        }
        if (event == null) {
            if (!caller.isCancelled()) {
                state.completeOffLaneExceptionally(caller, new LiveKitException(
                        "Failed to publish track: missing callback"));
            }
            return;
        }
        if (!isSessionActive(generation) || localParticipant != local) {
            state.runtime().dropOwnedHandles(event);
            if (!caller.isCancelled()) {
                state.completeOffLaneExceptionally(caller, new LiveKitException(
                        "Room session closed while publishing track"));
            }
            return;
        }
        PublishTrackCallback callback = event.getPublishTrack();
        if (callback.hasError() && !callback.getError().isEmpty()) {
            state.runtime().dropOwnedHandles(event);
            if (!caller.isCancelled()) {
                state.completeOffLaneExceptionally(caller, new LiveKitException(
                        "Failed to publish track: " + callback.getError()));
            }
            return;
        }
        if (!callback.hasPublication()) {
            state.runtime().dropOwnedHandles(event);
            if (!caller.isCancelled()) {
                state.completeOffLaneExceptionally(caller, new LiveKitException(
                        "PublishTrackCallback did not include a publication"));
            }
            return;
        }
        OwnedTrackPublication owned = callback.getPublication();
        long handleId = owned.getHandle().getId();
        if (handleId == 0L) {
            state.runtime().dropOwnedHandles(event);
            if (!caller.isCancelled()) {
                state.completeOffLaneExceptionally(caller, new LiveKitException(
                        "PublishTrackCallback included an invalid publication handle"));
            }
            return;
        }
        TrackPublicationSnapshot snapshot =
                DomainProtoMapping.publicationSnapshot(owned.getInfo());
        String sid = snapshot.sid();
        if (caller.isCancelled()) {
            // Late success after caller cancellation: compensate native state
            // by unpublishing the just-created publication and releasing both
            // the callback publication handle and the abandoned track handle.
            markLocalSidAbandoned(sid);
            compensateUnpublishTrack(generation, local, sid);
            state.runtime().dropHandle(handleId);
            closeQuietly(() -> DomainInternals.closeTrackHandle(track));
            return;
        }
        LocalTrackPublication publication;
        try {
            publication = new LocalTrackPublication(room, snapshot, handleId);
        } catch (Throwable t) {
            if (caller.isCancelled()) {
                markLocalSidAbandoned(sid);
                compensateUnpublishTrack(generation, local, sid);
                state.runtime().dropHandle(handleId);
                closeQuietly(() -> DomainInternals.closeTrackHandle(track));
            } else {
                state.runtime().dropHandle(handleId);
                state.completeOffLaneExceptionally(caller, new LiveKitException(
                        "Failed to adopt published track handle", t));
            }
            return;
        }
        DomainInternals.updatePublicationTrack(publication, track);
        DomainInternals.updateTrackSid(track, publication.sid());
        LocalTrackPublication existing =
                DomainInternals.getLocalPublication(local, publication.sid());
        if (existing != null && existing != publication) {
            closePublicationHandles(existing);
        }
        DomainInternals.putLocalPublication(local, publication);
        if (pendingLocalPublishedSids.remove(publication.sid())) {
            handleLocalTrackPublished(publication);
        }
        if (pendingLocalSubscribedSids.remove(publication.sid())) {
            handleLocalTrackSubscribed(publication);
        }
        final LocalTrackPublication deliveredPublication = publication;
        state.runtime().runOnApplicationExecutor(() -> {
            boolean delivered = caller.complete(deliveredPublication);
            if (!delivered) {
                state.executeOnLane(() -> compensateAdoptedTrackPublication(
                        generation, local, deliveredPublication, track));
            }
        });
    }

    private void markLocalSidAbandoned(String sid) {
        if (sid == null || sid.isEmpty()) {
            return;
        }
        abandonedLocalPublicationSids.add(sid);
        pendingLocalPublishedSids.remove(sid);
        pendingLocalSubscribedSids.remove(sid);
    }

    private void compensateUnpublishTrack(
            long generation, LocalParticipant local, String sid) {
        if (sid == null || sid.isEmpty()
                || !isSessionActive(generation) || localParticipant != local) {
            return;
        }
        try {
            CompletableFuture<Void> compensating = DomainInternals.withLocalParticipantHandle(
                    local, localHandle -> state.runtime().sendAsyncRequest(
                            asyncId -> FfiRequest.newBuilder()
                                    .setUnpublishTrack(UnpublishTrackRequest.newBuilder()
                                            .setLocalParticipantHandle(localHandle)
                                            .setTrackSid(sid)
                                            .setStopOnUnpublish(true)
                                            .setRequestAsyncId(asyncId)
                                            .buildPartial())
                                    .buildPartial(),
                            FfiEvent.MessageCase.UNPUBLISH_TRACK,
                            response -> response.getUnpublishTrack().getAsyncId(),
                            event -> {
                                UnpublishTrackCallback callback = event.getUnpublishTrack();
                                if (callback.hasError() && !callback.getError().isEmpty()) {
                                    throw new LiveKitException(
                                            "Compensating unpublish failed: "
                                                    + callback.getError());
                                }
                                return null;
                            },
                            event -> state.runtime().dropOwnedHandles(event)));
            compensating.whenComplete((ignored, error) -> {
                if (error != null) {
                    LOGGER.warn("Failed to compensate abandoned track publication {}",
                            sid, unwrap(error));
                }
            });
        } catch (Throwable t) {
            LOGGER.warn("Failed to compensate abandoned track publication {}", sid, t);
        }
    }

    private void compensateAdoptedTrackPublication(
            long generation,
            LocalParticipant local,
            LocalTrackPublication publication,
            LocalTrack track) {
        String sid = publication.sid();
        markLocalSidAbandoned(sid);
        compensateUnpublishTrack(generation, local, sid);
        if (DomainInternals.removeLocalPublication(local, sid) == publication) {
            closePublicationHandles(publication);
        } else if (track != null) {
            closeQuietly(() -> DomainInternals.closeTrackHandle(track));
            closeQuietly(() -> DomainInternals.closePublicationHandle(publication));
        }
    }

    public CompletableFuture<Void> unpublishTrack(LocalParticipant origin, String trackSid) {
        LocalParticipant local = origin;
        if (local == null || localParticipant != local) {
            return CompletableFuture.failedFuture(
                    new LiveKitException("Local participant belongs to an expired room session"));
        }
        if (!state.isConnected()) {
            return CompletableFuture.failedFuture(new LiveKitException("Room is not connected"));
        }
        long generation = state.generation();
        CompletableFuture<Void> caller = new CompletableFuture<>();
        try {
            DomainInternals.withLocalParticipantHandle(local, localHandle -> {
                state.sendOrderedRequest(
                        asyncId -> FfiRequest.newBuilder()
                                .setUnpublishTrack(UnpublishTrackRequest.newBuilder()
                                        .setLocalParticipantHandle(localHandle)
                                        .setTrackSid(trackSid)
                                        .setStopOnUnpublish(true)
                                        .setRequestAsyncId(asyncId)
                                        .buildPartial())
                                .buildPartial(),
                        FfiEvent.MessageCase.UNPUBLISH_TRACK,
                        response -> response.getUnpublishTrack().getAsyncId(),
                        (event, error) -> completeUnpublishTrack(
                                caller, generation, local, trackSid, event, error));
                return null;
            });
        } catch (Throwable t) {
            return CompletableFuture.failedFuture(new LiveKitException(
                    "Failed to unpublish track: " + messageOf(t), t));
        }
        return caller;
    }

    private void completeUnpublishTrack(
            CompletableFuture<Void> caller,
            long generation,
            LocalParticipant local,
            String trackSid,
            FfiEvent event,
            Throwable error) {
        if (error != null) {
            if (!caller.isCancelled()) {
                Throwable cause = unwrap(error);
                state.completeOffLaneExceptionally(caller, new LiveKitException(
                        "Failed to unpublish track: " + messageOf(cause), cause));
            }
            return;
        }
        // Generation checks apply even when the caller cancelled: a delayed
        // callback from an earlier session must never retire a newer session.
        if (!isSessionActive(generation) || localParticipant != local) {
            if (!caller.isCancelled()) {
                state.completeOffLaneExceptionally(caller,
                        new LiveKitException("Room session closed while unpublishing track"));
            }
            return;
        }
        if (event == null) {
            if (!caller.isCancelled()) {
                state.completeOffLaneExceptionally(caller,
                        new LiveKitException("Failed to unpublish track: missing callback"));
            }
            return;
        }
        UnpublishTrackCallback callback = event.getUnpublishTrack();
        if (callback.hasError() && !callback.getError().isEmpty()) {
            if (!caller.isCancelled()) {
                state.completeOffLaneExceptionally(caller, new LiveKitException(
                        "Failed to unpublish track: " + callback.getError()));
            }
            return;
        }
        retireLocalPublication(trackSid);
        if (!caller.isCancelled()) {
            state.completeOffLane(caller, null);
        }
    }

    public CompletableFuture<LocalDataTrack> publishDataTrack(
            LocalParticipant origin, String name) {
        Objects.requireNonNull(name, "name");
        LocalParticipant local = origin;
        if (local == null || localParticipant != local) {
            return CompletableFuture.failedFuture(
                    new LiveKitException("Local participant belongs to an expired room session"));
        }
        if (!state.isConnected()) {
            return CompletableFuture.failedFuture(new LiveKitException("Room is not connected"));
        }
        long generation = state.generation();
        CompletableFuture<LocalDataTrack> caller = new CompletableFuture<>();
        try {
            DomainInternals.withLocalParticipantHandle(local, localHandle -> {
                state.sendOrderedRequest(
                        asyncId -> FfiRequest.newBuilder()
                                .setPublishDataTrack(PublishDataTrackRequest.newBuilder()
                                        .setLocalParticipantHandle(localHandle)
                                        .setOptions(DataTrackOptions.newBuilder()
                                                .setName(name)
                                                .buildPartial())
                                        .setRequestAsyncId(asyncId)
                                        .buildPartial())
                                .buildPartial(),
                        FfiEvent.MessageCase.PUBLISH_DATA_TRACK,
                        response -> response.getPublishDataTrack().getAsyncId(),
                        (event, error) -> completePublishDataTrack(
                                caller, generation, local, name, event, error));
                return null;
            });
        } catch (Throwable t) {
            return CompletableFuture.failedFuture(new LiveKitException(
                    "Failed to publish data track: " + messageOf(t), t));
        }
        return caller;
    }

    private void completePublishDataTrack(
            CompletableFuture<LocalDataTrack> caller,
            long generation,
            LocalParticipant local,
            String name,
            FfiEvent event,
            Throwable error) {
        if (error != null) {
            if (event != null) {
                state.runtime().dropOwnedHandles(event);
            }
            if (!caller.isCancelled()) {
                Throwable cause = unwrap(error);
                state.completeOffLaneExceptionally(caller, new LiveKitException(
                        "Failed to publish data track: " + messageOf(cause), cause));
            }
            return;
        }
        if (!isSessionActive(generation) || localParticipant != local) {
            state.runtime().dropOwnedHandles(event);
            if (!caller.isCancelled()) {
                state.completeOffLaneExceptionally(caller, new LiveKitException(
                        "Room session closed while publishing data track " + name));
            }
            return;
        }
        if (event == null) {
            if (!caller.isCancelled()) {
                state.completeOffLaneExceptionally(caller, new LiveKitException(
                        "Failed to publish data track: missing callback"));
            }
            return;
        }
        PublishDataTrackCallback callback = event.getPublishDataTrack();
        if (callback.hasError()) {
            state.runtime().dropOwnedHandles(event);
            if (!caller.isCancelled()) {
                var protoError = callback.getError();
                state.completeOffLaneExceptionally(caller, new LiveKitException(
                        "Failed to publish data track: " + protoError.getMessage()
                                + " (code " + protoError.getCode().getNumber() + ")"));
            }
            return;
        }
        if (!callback.hasTrack()) {
            state.runtime().dropOwnedHandles(event);
            if (!caller.isCancelled()) {
                state.completeOffLaneExceptionally(caller, new LiveKitException(
                        "PublishDataTrackCallback did not include a track"));
            }
            return;
        }
        long handleId = callback.getTrack().getHandle().getId();
        if (handleId == 0L) {
            state.runtime().dropOwnedHandles(event);
            if (!caller.isCancelled()) {
                state.completeOffLaneExceptionally(caller, new LiveKitException(
                        "PublishDataTrackCallback included an invalid handle"));
            }
            return;
        }
        if (caller.isCancelled()) {
            compensateUnpublishLocalDataTrack(generation, handleId);
            state.runtime().dropHandle(handleId);
            return;
        }
        LocalDataTrack track;
        try {
            DataTrackInfo info = DomainProtoMapping.dataTrackInfo(callback.getTrack().getInfo());
            track = new LocalDataTrack(room, handleId, info);
        } catch (Throwable t) {
            if (caller.isCancelled()) {
                compensateUnpublishLocalDataTrack(generation, handleId);
                state.runtime().dropHandle(handleId);
            } else {
                state.runtime().dropHandle(handleId);
                state.completeOffLaneExceptionally(caller, new LiveKitException(
                        "Failed to adopt published data track handle", t));
            }
            return;
        }
        final LocalDataTrack deliveredTrack = track;
        state.runtime().runOnApplicationExecutor(() -> {
            boolean delivered = caller.complete(deliveredTrack);
            if (!delivered) {
                state.executeOnLane(() -> compensateAdoptedLocalDataTrack(
                        generation, deliveredTrack));
            }
        });
    }

    private void compensateUnpublishLocalDataTrack(long generation, long trackHandle) {
        if (!state.isConnected() || state.generation() != generation) {
            return;
        }
        try {
            state.runtime().sendRequest(FfiRequest.newBuilder()
                    .setLocalDataTrackUnpublish(LocalDataTrackUnpublishRequest.newBuilder()
                            .setTrackHandle(trackHandle)
                            .buildPartial())
                    .buildPartial());
        } catch (Throwable t) {
            LOGGER.warn("Failed to compensate abandoned local data track {}", trackHandle, t);
        }
    }

    private void compensateAdoptedLocalDataTrack(
            long generation, LocalDataTrack track) {
        if (isSessionActive(generation)) {
            try {
                track.unpublish();
            } catch (Throwable t) {
                LOGGER.warn("Failed to unpublish abandoned data track {}", track.info().sid(), t);
            }
        }
        closeQuietly(track::close);
    }

    public CompletableFuture<Void> publishData(
            LocalParticipant origin, byte[] payload, DataPublishOptions options) {
        Objects.requireNonNull(payload, "payload");
        DataPublishOptions effective =
                options == null ? DataPublishOptions.defaults() : options;
        LocalParticipant local = origin;
        if (local == null || localParticipant != local) {
            return CompletableFuture.failedFuture(
                    new LiveKitException("Local participant belongs to an expired room session"));
        }
        if (!state.isConnected()) {
            return CompletableFuture.failedFuture(new LiveKitException("Room is not connected"));
        }
        long generation = state.generation();
        FfiRuntime runtime = state.runtime();
        NativeBuffer buffer;
        try {
            buffer = runtime.allocateBuffer(payload);
        } catch (Throwable t) {
            return CompletableFuture.failedFuture(
                    new LiveKitException("Failed to allocate data buffer", t));
        }
        BufferGuard guard = new BufferGuard(buffer);
        long address = buffer.address();
        int length = buffer.length();
        // Private native-completion future. Only the actual native callback,
        // submission rejection, or terminal runtime failure completes it and
        // releases the buffer; the returned caller future is an independent
        // shielded copy whose cancellation/timeout cannot free native memory.
        CompletableFuture<Void> completion = new CompletableFuture<>();
        CompletableFuture<Void> caller = new CompletableFuture<>();
        try {
            DomainInternals.withLocalParticipantHandle(local, localHandle -> {
                state.sendOrderedRequest(
                        asyncId -> {
                            PublishDataRequest.Builder request = PublishDataRequest.newBuilder()
                                    .setLocalParticipantHandle(localHandle)
                                    .setDataPtr(address)
                                    .setDataLen(length)
                                    .setReliable(effective.kind() == DataPacketKind.RELIABLE)
                                    .addAllDestinationIdentities(effective.destinationIdentities())
                                    .setRequestAsyncId(asyncId);
                            if (effective.topic() != null) {
                                request.setTopic(effective.topic());
                            }
                            return FfiRequest.newBuilder()
                                    .setPublishData(request.buildPartial())
                                    .buildPartial();
                        },
                        FfiEvent.MessageCase.PUBLISH_DATA,
                        response -> response.getPublishData().getAsyncId(),
                        (event, error) -> completePublishData(
                                completion, generation, local, guard, event, error));
                return null;
            });
        } catch (Throwable t) {
            guard.close();
            return CompletableFuture.failedFuture(new LiveKitException(
                    "Failed to publish data: " + messageOf(t), t));
        }
        completion.whenComplete((ignored, error) -> {
            if (caller.isDone()) {
                return;
            }
            if (error != null) {
                state.completeOffLaneExceptionally(caller, unwrap(error));
            } else {
                state.completeOffLane(caller, null);
            }
        });
        return caller;
    }

    private void completePublishData(
            CompletableFuture<Void> completion,
            long generation,
            LocalParticipant local,
            BufferGuard guard,
            FfiEvent event,
            Throwable error) {
        Throwable failure = null;
        try {
            if (error != null) {
                Throwable cause = unwrap(error);
                failure = new LiveKitException(
                        "Failed to publish data: " + messageOf(cause), cause);
            } else if (!isSessionActive(generation, local)) {
                failure = new LiveKitException("Room session closed while publishing data");
            } else if (event != null) {
                state.runtime().dropOwnedHandles(event);
                PublishDataCallback callback = event.getPublishData();
                if (callback.hasError() && !callback.getError().isEmpty()) {
                    failure = new LiveKitException(
                            "Failed to publish data: " + callback.getError());
                }
            } else {
                failure = new LiveKitException("Failed to publish data: missing callback");
            }
        } finally {
            // Close before completing the private completion future so
            // observers of the caller copy always see the native buffer
            // released.
            guard.close();
        }
        if (failure != null) {
            state.completeOffLaneExceptionally(completion, failure);
        } else {
            state.completeOffLane(completion, null);
        }
    }

    public CompletableFuture<Void> setMetadata(
            LocalParticipant origin, String metadata) {
        LocalParticipant local = origin;
        if (local == null || localParticipant != local) {
            return CompletableFuture.failedFuture(
                    new LiveKitException("Local participant belongs to an expired room session"));
        }
        if (!state.isConnected()) {
            return CompletableFuture.failedFuture(new LiveKitException("Room is not connected"));
        }
        long generation = state.generation();
        CompletableFuture<Void> caller = new CompletableFuture<>();
        try {
            DomainInternals.withLocalParticipantHandle(local, localHandle -> {
                state.sendOrderedRequest(
                        asyncId -> FfiRequest.newBuilder()
                                .setSetLocalMetadata(SetLocalMetadataRequest.newBuilder()
                                        .setLocalParticipantHandle(localHandle)
                                        .setMetadata(metadata)
                                        .setRequestAsyncId(asyncId)
                                        .buildPartial())
                                .buildPartial(),
                        FfiEvent.MessageCase.SET_LOCAL_METADATA,
                        response -> response.getSetLocalMetadata().getAsyncId(),
                        (event, error) -> completeSetLocal(
                                caller, generation, local, "metadata", event, error,
                                e -> {
                                    SetLocalMetadataCallback callback = e.getSetLocalMetadata();
                                    return callback.hasError() && !callback.getError().isEmpty()
                                            ? callback.getError()
                                            : null;
                                }));
                return null;
            });
        } catch (Throwable t) {
            return CompletableFuture.failedFuture(
                    new LiveKitException("Failed to set metadata: " + messageOf(t), t));
        }
        return caller;
    }

    public CompletableFuture<Void> setName(LocalParticipant origin, String name) {
        LocalParticipant local = origin;
        if (local == null || localParticipant != local) {
            return CompletableFuture.failedFuture(
                    new LiveKitException("Local participant belongs to an expired room session"));
        }
        if (!state.isConnected()) {
            return CompletableFuture.failedFuture(new LiveKitException("Room is not connected"));
        }
        long generation = state.generation();
        CompletableFuture<Void> caller = new CompletableFuture<>();
        try {
            DomainInternals.withLocalParticipantHandle(local, localHandle -> {
                state.sendOrderedRequest(
                        asyncId -> FfiRequest.newBuilder()
                                .setSetLocalName(SetLocalNameRequest.newBuilder()
                                        .setLocalParticipantHandle(localHandle)
                                        .setName(name)
                                        .setRequestAsyncId(asyncId)
                                        .buildPartial())
                                .buildPartial(),
                        FfiEvent.MessageCase.SET_LOCAL_NAME,
                        response -> response.getSetLocalName().getAsyncId(),
                        (event, error) -> completeSetLocal(
                                caller, generation, local, "name", event, error,
                                e -> {
                                    SetLocalNameCallback callback = e.getSetLocalName();
                                    return callback.hasError() && !callback.getError().isEmpty()
                                            ? callback.getError()
                                            : null;
                                }));
                return null;
            });
        } catch (Throwable t) {
            return CompletableFuture.failedFuture(
                    new LiveKitException("Failed to set name: " + messageOf(t), t));
        }
        return caller;
    }

    public CompletableFuture<Void> setAttributes(
            LocalParticipant origin, Map<String, String> attributes) {
        Objects.requireNonNull(attributes, "attributes");
        LocalParticipant local = origin;
        if (local == null || localParticipant != local) {
            return CompletableFuture.failedFuture(
                    new LiveKitException("Local participant belongs to an expired room session"));
        }
        if (!state.isConnected()) {
            return CompletableFuture.failedFuture(new LiveKitException("Room is not connected"));
        }
        long generation = state.generation();
        List<Map.Entry<String, String>> entries = new ArrayList<>();
        for (Map.Entry<String, String> entry : attributes.entrySet()) {
            entries.add(Map.entry(entry.getKey(), entry.getValue()));
        }
        CompletableFuture<Void> caller = new CompletableFuture<>();
        try {
            DomainInternals.withLocalParticipantHandle(local, localHandle -> {
                state.sendOrderedRequest(
                        asyncId -> {
                            SetLocalAttributesRequest.Builder request =
                                    SetLocalAttributesRequest.newBuilder()
                                            .setLocalParticipantHandle(localHandle)
                                            .setRequestAsyncId(asyncId);
                            for (Map.Entry<String, String> entry : entries) {
                                request.addAttributes(AttributesEntry.newBuilder()
                                        .setKey(entry.getKey())
                                        .setValue(entry.getValue())
                                        .buildPartial());
                            }
                            return FfiRequest.newBuilder()
                                    .setSetLocalAttributes(request.buildPartial())
                                    .buildPartial();
                        },
                        FfiEvent.MessageCase.SET_LOCAL_ATTRIBUTES,
                        response -> response.getSetLocalAttributes().getAsyncId(),
                        (event, error) -> completeSetLocal(
                                caller, generation, local, "attributes", event, error,
                                e -> {
                                    SetLocalAttributesCallback callback = e.getSetLocalAttributes();
                                    return callback.hasError() && !callback.getError().isEmpty()
                                            ? callback.getError()
                                            : null;
                                }));
                return null;
            });
        } catch (Throwable t) {
            return CompletableFuture.failedFuture(
                    new LiveKitException("Failed to set attributes: " + messageOf(t), t));
        }
        return caller;
    }

    private void completeSetLocal(
            CompletableFuture<Void> caller,
            long generation,
            LocalParticipant local,
            String field,
            FfiEvent event,
            Throwable error,
            Function<FfiEvent, String> errorExtractor) {
        if (caller.isCancelled()) {
            return;
        }
        if (error != null) {
            Throwable cause = unwrap(error);
            state.completeOffLaneExceptionally(caller,
                    new LiveKitException("Failed to set " + field + ": " + messageOf(cause),
                            cause));
            return;
        }
        if (!isSessionActive(generation, local)) {
            state.completeOffLaneExceptionally(caller,
                    new LiveKitException("Room session closed while setting " + field));
            return;
        }
        if (event == null) {
            state.completeOffLaneExceptionally(caller,
                    new LiveKitException("Failed to set " + field + ": missing callback"));
            return;
        }
        String remoteError = errorExtractor.apply(event);
        if (remoteError != null) {
            state.completeOffLaneExceptionally(caller,
                    new LiveKitException("Failed to set " + field + ": " + remoteError));
            return;
        }
        state.completeOffLane(caller, null);
    }

    public CompletableFuture<Void> setTrackSubscriptionPermissions(
            LocalParticipant origin,
            boolean allowAllParticipants,
            List<ParticipantTrackPermission> permissions) {
        LocalParticipant local = origin;
        if (local == null || localParticipant != local) {
            return CompletableFuture.failedFuture(
                    new LiveKitException("Local participant belongs to an expired room session"));
        }
        if (!state.isConnected()) {
            return CompletableFuture.failedFuture(new LiveKitException("Room is not connected"));
        }
        FfiRuntime runtime = state.runtime();
        try {
            DomainInternals.withLocalParticipantHandle(local, localHandle -> {
                SetTrackSubscriptionPermissionsRequest.Builder builder =
                        SetTrackSubscriptionPermissionsRequest.newBuilder()
                                .setLocalParticipantHandle(localHandle)
                                .setAllParticipantsAllowed(allowAllParticipants);
                for (ParticipantTrackPermission permission : permissions) {
                    builder.addPermissions(
                            io.github.kongweiguang.livekit.rtc.internal.proto
                                    .ParticipantTrackPermission.newBuilder()
                                    .setParticipantIdentity(permission.participantIdentity())
                                    .setAllowAll(permission.allowAll())
                                    .addAllAllowedTrackSids(permission.allowedTrackSids())
                                    .buildPartial());
                }
                runtime.sendRequest(FfiRequest.newBuilder()
                        .setSetTrackSubscriptionPermissions(builder.buildPartial())
                        .buildPartial());
                return null;
            });
            return CompletableFuture.completedFuture(null);
        } catch (Throwable t) {
            return CompletableFuture.failedFuture(new LiveKitException(
                    "Failed to set track subscription permissions", t));
        }
    }

    // ------------------------------------------------------------------
    // Shared helpers
    // ------------------------------------------------------------------

    private boolean isSessionActive(long generation) {
        return state.generation() == generation
                && state.isConnected()
                && localParticipant != null;
    }

    private boolean isSessionActive(long generation, LocalParticipant caller) {
        return caller != null && localParticipant == caller && isSessionActive(generation);
    }

    private Participant retrieveParticipant(String identity) {
        if (identity == null || identity.isEmpty()) {
            return null;
        }
        LocalParticipant local = localParticipant;
        if (local != null && identity.equals(local.identity())) {
            return local;
        }
        return remoteParticipants.get(identity);
    }

    private static TrackPublication findPublication(Participant participant, String sid) {
        if (participant instanceof LocalParticipant local) {
            return DomainInternals.getLocalPublication(local, sid);
        }
        if (participant instanceof RemoteParticipant remote) {
            return DomainInternals.getRemotePublication(remote, sid);
        }
        return null;
    }

    private void refreshRemoteView() {
        remoteParticipantsView =
                Collections.unmodifiableMap(new LinkedHashMap<>(remoteParticipants));
    }

    private void closeParticipantHandles(Participant participant) {
        if (participant instanceof LocalParticipant local) {
            for (LocalTrackPublication publication
                    : new ArrayList<>(local.trackPublications().values())) {
                closePublicationHandles(publication);
            }
        } else if (participant instanceof RemoteParticipant remote) {
            for (RemoteTrackPublication publication
                    : new ArrayList<>(remote.trackPublications().values())) {
                closePublicationHandles(publication);
            }
        }
        closeQuietly(() -> DomainInternals.closeParticipantHandle(participant));
    }

    private void closePublicationHandles(TrackPublication publication) {
        Track track = publication.track();
        DomainInternals.clearPublicationTrack(publication);
        if (track != null) {
            DomainInternals.detachTrackFromRoom(track);
            closeQuietly(() -> DomainInternals.closeTrackHandle(track));
        }
        if (publication instanceof LocalTrackPublication localPublication) {
            DomainInternals.failFirstSubscription(
                    localPublication, new LiveKitException("Room session closed"));
        }
        closeQuietly(() -> DomainInternals.closePublicationHandle(publication));
    }

    private static void closeQuietly(AutoCloseable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Throwable t) {
            LOGGER.warn("Failed to close domain resource", t);
        }
    }

    private static Throwable unwrap(Throwable error) {
        Throwable current = error;
        while ((current instanceof CompletionException
                || current instanceof ExecutionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    private static String messageOf(Throwable t) {
        return t == null || t.getMessage() == null || t.getMessage().isEmpty()
                ? String.valueOf(t)
                : t.getMessage();
    }

    private static final class BufferGuard {

        private final NativeBuffer buffer;
        private final AtomicBoolean closed = new AtomicBoolean();

        private BufferGuard(NativeBuffer buffer) {
            this.buffer = buffer;
        }

        private void close() {
            if (closed.compareAndSet(false, true)) {
                buffer.close();
            }
        }
    }
}
