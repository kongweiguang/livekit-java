/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.track;

import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.internal.room.DomainInternals;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;

/** Publication of a locally published track. */
public final class LocalTrackPublication extends TrackPublication {

    static {
        DomainInternals.registerLocalPublicationAccess(
                new DomainInternals.LocalTrackPublicationAccess() {
                    @Override
                    public boolean completeFirstSubscription(
                            LocalTrackPublication publication) {
                        return publication.completeFirstSubscriptionInternal();
                    }

                    @Override
                    public void failFirstSubscription(
                            LocalTrackPublication publication, Throwable error) {
                        publication.failFirstSubscriptionInternal(error);
                    }

                    @Override
                    public boolean markPublishEventEmitted(
                            LocalTrackPublication publication) {
                        return publication.publishEventEmitted.compareAndSet(false, true);
                    }

                    @Override
                    public boolean markSubscriptionEventEmitted(
                            LocalTrackPublication publication) {
                        return publication.subscriptionEventEmitted.compareAndSet(false, true);
                    }
                });
    }

    private final CompletableFuture<Void> firstSubscription = new CompletableFuture<>();
    private final AtomicBoolean firstSubscriptionClaimed = new AtomicBoolean();
    private final AtomicBoolean publishEventEmitted = new AtomicBoolean();
    private final AtomicBoolean subscriptionEventEmitted = new AtomicBoolean();

    /** Internal SDK constructor used when processing {@code publish_track}. */
    public LocalTrackPublication(Room room, TrackPublicationSnapshot snapshot, long handleId) {
        super(room, snapshot, handleId);
    }

    @Override
    public LocalTrack track() {
        Track current = super.track();
        return current == null ? null : (LocalTrack) current;
    }

    /**
     * Resolves when the server reports the first subscriber for this local
     * publication. The returned future is an independent shielded copy:
     * cancelling it never cancels the publication's shared wait.
     */
    public CompletableFuture<Void> waitForSubscription() {
        CompletableFuture<Void> copy = new CompletableFuture<>();
        firstSubscription.whenComplete((ignored, error) -> {
            if (error == null) {
                copy.complete(null);
            } else {
                Throwable current = error;
                while ((current instanceof CompletionException
                        || current instanceof ExecutionException)
                        && current.getCause() != null) {
                    current = current.getCause();
                }
                copy.completeExceptionally(current);
            }
        });
        return copy;
    }

    private boolean completeFirstSubscriptionInternal() {
        // Claim the terminal outcome synchronously on the room state lane
        // before scheduling off-lane completion so a later disconnect or
        // unsubscribe can never overtake an earlier subscribed event.
        if (!firstSubscriptionClaimed.compareAndSet(false, true)) {
            return false;
        }
        runtimeInternal().runOnApplicationExecutor(() -> firstSubscription.complete(null));
        return true;
    }

    private void failFirstSubscriptionInternal(Throwable error) {
        if (!firstSubscriptionClaimed.compareAndSet(false, true)) {
            return;
        }
        runtimeInternal().runOnApplicationExecutor(
                () -> firstSubscription.completeExceptionally(error));
    }
}
