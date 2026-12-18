/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.rtc.examples;

import io.github.kongweiguang.livekit.rtc.LiveKitRtc;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Minimal half-duplex, turn-based voice bot with echo as the default processor. */
public final class VoiceBotDemo {

    private static final Logger LOGGER = LoggerFactory.getLogger(VoiceBotDemo.class);
    static final int SAMPLE_RATE = SpeechTurnDetector.SAMPLE_RATE;
    static final double RMS_THRESHOLD = 500.0;
    static final String EVENT_TOPIC = "bot.events";
    static final String STATUS_RPC = "bot.status";
    private static final String DEFAULT_DEV_URL = "ws://localhost:7880";

    private VoiceBotDemo() {
    }

    public static void main(String[] args) {
        DemoOptions options;
        try {
            options = DemoOptions.parse(args, System.getenv());
        } catch (IllegalArgumentException e) {
            System.err.println(e.getMessage());
            printUsage();
            System.exit(2);
            return;
        }
        if (options.help()) {
            printUsage();
            return;
        }

        int exitCode = 0;
        try {
            runBot(options);
        } catch (Throwable t) {
            exitCode = 1;
            Throwable cause = unwrap(t);
            System.err.println("Voice bot stopped: " + cause.getMessage());
            if (cause instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            if (options.verbose()) {
                cause.printStackTrace();
            } else {
                LOGGER.debug("Voice bot failure", cause);
            }
        }
        if (exitCode != 0) {
            System.exit(exitCode);
        }
    }

    /**
     * Owns process-wide shutdown separately from track replacement so a new
     * remote track never tears down the SDK runtime used by its replacement.
     */
    private static void runBot(DemoOptions options) throws Exception {
        runBot(options, echoProcessor());
    }

    /**
     * Embedding entry point for a custom STT -> LLM -> TTS processor. Like the
     * CLI, this runs one bot per process and shuts down the process-wide SDK.
     */
    public static void run(
            String url,
            String token,
            String room,
            String identity,
            TurnProcessor processor) throws Exception {
        DemoOptions options = new DemoOptions(
                requireConfigValue(url, "url"),
                requireConfigValue(token, "token"),
                requireConfigValue(room, "room"),
                requireConfigValue(identity, "identity"),
                false, false, false);
        runBot(options, Objects.requireNonNull(processor, "processor"));
    }

    private static void runBot(DemoOptions options, TurnProcessor processor) throws Exception {
        VoiceBotRuntime bot = new VoiceBotRuntime(options, processor);
        Thread shutdownHook = new Thread(() -> {
            bot.close();
            LiveKitRtc.shutdown();
        }, "voice-bot-shutdown");
        boolean hookAdded = false;
        try {
            Runtime.getRuntime().addShutdownHook(shutdownHook);
            hookAdded = true;
            bot.run();
        } finally {
            bot.close();
            LiveKitRtc.shutdown();
            if (hookAdded) {
                try {
                    Runtime.getRuntime().removeShutdownHook(shutdownHook);
                } catch (IllegalStateException ignored) {
                    // JVM shutdown is already running the hook.
                }
            }
        }
    }

    private static Throwable unwrap(Throwable error) {
        Throwable current = error;
        while ((current instanceof ExecutionException
                || current instanceof java.util.concurrent.CompletionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    private static void printUsage() {
        System.out.println("""
                Usage: VoiceBotDemo [--dev] [options]

                Connection (choose one):
                  LIVEKIT_URL + LIVEKIT_TOKEN   Use an existing LiveKit deployment
                  --dev                        Mint a devkey/secret token locally

                Options:
                  --room <name>       Room name (default: voice-demo)
                  --identity <id>     Participant identity (default: java-bot)
                  --verbose           Show diagnostic failures and dropped-frame notices
                  --help, -h          Show this help

                Examples:
                  VoiceBotDemo --dev --room voice-demo
                  LIVEKIT_URL=wss://example.livekit.cloud LIVEKIT_TOKEN=... VoiceBotDemo

                DataStream topic: bot.events
                Sync RPC method:  bot.status
                """);
    }

    /**
     * Single STT -> LLM -> TTS extension point. Implementations receive one
     * bounded turn and return 48 kHz mono PCM; the default simply echoes it.
     */
    @FunctionalInterface
    public interface TurnProcessor {
        /** Returns bounded 48 kHz mono PCM, or an empty frame for no response. */
        TurnResponse process(Turn turn) throws Exception;
    }

    /** Immutable processor input; audio includes pre-roll and trailing silence. */
    public record Turn(String speakerIdentity, AudioFrame audio, Duration speechDuration) {
        public Turn {
            requireIdentity(speakerIdentity);
            validateAudio(audio);
            Objects.requireNonNull(speechDuration, "speechDuration");
            if (speechDuration.isNegative()) {
                throw new IllegalArgumentException("speechDuration must not be negative");
            }
        }
    }

    /** Processor output; an empty frame is a valid no-playback response. */
    public record TurnResponse(AudioFrame audio) {
        public TurnResponse {
            validateAudio(audio);
        }
    }

    public enum BotState {
        IDLE,
        LISTENING,
        SPEAKING,
        CLOSED
    }

    /** Returns the deliberately small default processor used by the CLI. */
    static TurnProcessor echoProcessor() {
        return turn -> new TurnResponse(turn.audio());
    }

    /** Keeps event formatting independent from native room code for offline tests. */
    static String eventText(Turn turn) {
        double seconds = turn.speechDuration().toNanos() / 1_000_000_000.0;
        return String.format(Locale.ROOT, "Received %.2fs of speech from %s",
                seconds, turn.speakerIdentity());
    }

    /** Produces compact JSON without adding a serialization dependency. */
    static String statusJson(BotState state, String activeSpeaker, long completedTurns) {
        Objects.requireNonNull(state, "state");
        Objects.requireNonNull(activeSpeaker, "activeSpeaker");
        if (completedTurns < 0) {
            throw new IllegalArgumentException("completedTurns must not be negative");
        }
        return "{\"state\":\"" + state.name()
                + "\",\"activeSpeaker\":\"" + jsonEscape(activeSpeaker)
                + "\",\"completedTurns\":" + completedTurns + "}";
    }

    private static String jsonEscape(String value) {
        StringBuilder escaped = new StringBuilder(value.length() + 8);
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '"' -> escaped.append("\\\"");
                case '\\' -> escaped.append("\\\\");
                case '\b' -> escaped.append("\\b");
                case '\f' -> escaped.append("\\f");
                case '\n' -> escaped.append("\\n");
                case '\r' -> escaped.append("\\r");
                case '\t' -> escaped.append("\\t");
                default -> {
                    if (c < 0x20) {
                        escaped.append(String.format(Locale.ROOT, "\\u%04x", (int) c));
                    } else {
                        escaped.append(c);
                    }
                }
            }
        }
        return escaped.toString();
    }

    private static void validateAudio(AudioFrame audio) {
        Objects.requireNonNull(audio, "audio");
        if (audio.sampleRate() != SAMPLE_RATE || audio.numChannels() != 1) {
            throw new IllegalArgumentException("Turn audio must be 48 kHz mono PCM");
        }
    }

    private static void requireIdentity(String identity) {
        if (identity == null || identity.isBlank()) {
            throw new IllegalArgumentException("speakerIdentity must not be blank");
        }
    }

    private static String requireConfigValue(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
        return value;
    }

    /** CLI parsing is environment-injectable and never accepts secrets as arguments. */
    record DemoOptions(
            String url,
            String token,
            String room,
            String identity,
            boolean devMode,
            boolean verbose,
            boolean help) {

        static DemoOptions parse(String[] args, Map<String, String> environment) {
            Objects.requireNonNull(args, "args");
            Objects.requireNonNull(environment, "environment");
            String room = "voice-demo";
            String identity = "java-bot";
            boolean dev = false;
            boolean verbose = false;
            boolean help = false;

            for (int i = 0; i < args.length; i++) {
                String arg = args[i];
                switch (arg) {
                    case "--dev" -> dev = true;
                    case "--verbose" -> verbose = true;
                    case "--help", "-h" -> help = true;
                    case "--room" -> room = requiredValue(args, ++i, arg, "room");
                    case "--identity" -> identity = requiredValue(args, ++i, arg, "identity");
                    default -> throw new IllegalArgumentException("Unknown argument: " + arg);
                }
            }

            if (help) {
                return new DemoOptions(null, null, room, identity, false, verbose, true);
            }
            String envUrl = env(environment, "LIVEKIT_URL");
            String envToken = env(environment, "LIVEKIT_TOKEN");
            if (envToken != null) {
                // Real credentials always win over --dev, avoiding accidental
                // replacement of a production token with a local dev token.
                if (envUrl == null) {
                    throw new IllegalArgumentException(
                            "LIVEKIT_URL must be set when LIVEKIT_TOKEN is used");
                }
                return new DemoOptions(
                        envUrl, envToken, room, identity, false, verbose, false);
            }
            if (!dev) {
                throw new IllegalArgumentException(
                        "Set LIVEKIT_URL and LIVEKIT_TOKEN, or pass --dev for a local server");
            }
            String url = envUrl == null ? DEFAULT_DEV_URL : envUrl;
            String token = DevAccessToken.generate("devkey", "secret", room, identity);
            return new DemoOptions(url, token, room, identity, true, verbose, false);
        }

        private static String requiredValue(
                String[] args, int index, String flag, String name) {
            if (index >= args.length) {
                throw new IllegalArgumentException("Missing value for " + flag);
            }
            String value = args[index];
            if (value == null || value.isBlank()) {
                throw new IllegalArgumentException(name + " must not be blank");
            }
            return value;
        }

        private static String env(Map<String, String> environment, String name) {
            String value = environment.get(name);
            return value == null || value.isBlank() ? null : value;
        }

        @Override
        public String toString() {
            return "DemoOptions[url=" + url + ", room=" + room + ", identity=" + identity
                    + ", devMode=" + devMode + ", verbose=" + verbose + ", help=" + help
                    + ", token=<redacted>]";
        }
    }
}
