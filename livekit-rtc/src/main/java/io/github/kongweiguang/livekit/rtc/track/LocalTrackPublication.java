/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.track;

import io.github.kongweiguang.livekit.rtc.Room;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;

/** Publication of a locally published track. */
public final class LocalTrackPublication extends TrackPublication {

    private final CompletableFuture<Void> firstSubscription = new CompletableFuture<>();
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

    /** Internal SDK plumbing: wakes the shared first-subscription wait once. */
    public boolean completeFirstSubscription() {
        return firstSubscription.complete(null);
    }

    /** Internal SDK plumbing: fails the shared wait when the publication is retired. */
    public void failFirstSubscription(Throwable error) {
        firstSubscription.completeExceptionally(error);
    }

    /** Internal SDK plumbing: returns true only for the first publish event. */
    public boolean markPublishEventEmitted() {
        return publishEventEmitted.compareAndSet(false, true);
    }

    /** Internal SDK plumbing: returns true only for the first subscription event. */
    public boolean markSubscriptionEventEmitted() {
        return subscriptionEventEmitted.compareAndSet(false, true);
    }
}
