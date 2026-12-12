package org.remus.resticexplorer.restic;

import lombok.extern.slf4j.Slf4j;
import org.remus.resticexplorer.config.exception.ProviderNotFoundException;
import org.remus.resticexplorer.config.exception.ResticCommandException;
import org.remus.resticexplorer.config.exception.ResticCommandTimeoutException;
import org.remus.resticexplorer.repository.data.ResticRepository;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

@Service
@Slf4j
public class ResticCommandService {

    /** How long to wait for the drain threads after the process has exited / been killed. */
    private static final long STREAM_JOIN_MILLIS = 2000;
    /** Grace period between SIGTERM and SIGKILL when terminating a restic process. */
    private static final long TERMINATE_GRACE_SECONDS = 5;
    /** Interval at which restic's child processes are recorded while waiting for it. */
    private static final long DESCENDANT_POLL_NANOS = TimeUnit.MILLISECONDS.toNanos(500);

    private final Map<String, ResticRepositoryProvider> providers;
    private final ObjectMapper objectMapper;

    @Value("${restic.binary:restic}")
    private String resticBinary;

    @Value("${restic.timeout:300}")
    private int timeoutSeconds;

    public ResticCommandService(List<ResticRepositoryProvider> providerList, ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
        this.providers = new HashMap<>();
        for (ResticRepositoryProvider provider : providerList) {
            providers.put(provider.getType(), provider);
        }
    }

    public List<Map<String, Object>> listSnapshots(ResticRepository repository) {
        String output = executeCommand(repository, "--no-lock", "snapshots", "--json");
        if (output.isBlank()) {
            return Collections.emptyList();
        }
        try {
            return objectMapper.readValue(output, new TypeReference<>() {});
        } catch (Exception e) {
            throw new ResticCommandException("Failed to parse snapshots response: " + e.getMessage(), e);
        }
    }

    /**
     * Repository-level statistics.
     *
     * @param mode counting mode: {@code restore-size} (default, logical size of all snapshots),
     *             {@code raw-data} (actual blob size on disk), {@code files-by-contents}, or
     *             {@code blobs-per-file}
     */
    public Map<String, Object> getStats(ResticRepository repository, String mode) {
        String output = executeCommand(repository, "--no-lock", "stats", "--mode", mode, "--json");
        if (output.isBlank()) {
            return Collections.emptyMap();
        }
        try {
            return objectMapper.readValue(output, new TypeReference<>() {});
        } catch (Exception e) {
            throw new ResticCommandException("Failed to parse stats response: " + e.getMessage(), e);
        }
    }

    /**
     * Per-snapshot statistics.
     *
     * @param mode counting mode: {@code restore-size} (default, logical size of the snapshot),
     *             {@code raw-data}, {@code files-by-contents}, or {@code blobs-per-file}
     */
    public Map<String, Object> getSnapshotStats(ResticRepository repository, String snapshotId, String mode) {
        String output = executeCommand(repository, "--no-lock", "stats", snapshotId, "--mode", mode, "--json");
        if (output.isBlank()) {
            return Collections.emptyMap();
        }
        try {
            return objectMapper.readValue(output, new TypeReference<>() {});
        } catch (Exception e) {
            log.warn("Failed to parse stats for snapshot {}: {}", snapshotId, e.getMessage());
            return Collections.emptyMap();
        }
    }

    public String checkRepository(ResticRepository repository) {
        return executeCommand(repository, "--no-lock", "check", "--read-data");
    }

    public List<String> listLocks(ResticRepository repository) {
        String output = executeCommand(repository, "--no-lock", "list", "locks");
        if (output.isBlank()) {
            return Collections.emptyList();
        }
        return Arrays.stream(output.trim().split("\n"))
                .filter(line -> !line.isBlank())
                .collect(Collectors.toList());
    }

    public void unlockRepository(ResticRepository repository) {
        executeCommand(repository, "unlock");
    }

    public InputStream downloadSnapshot(ResticRepository repository, String snapshotId) {
        ResticRepositoryProvider provider = getProvider(repository);
        Map<String, String> env = provider.buildEnvironment(repository);
        String repoUrl = provider.buildRepositoryUrl(repository);

        List<String> command = new ArrayList<>();
        command.add(resticBinary);
        command.add("-r");
        command.add(repoUrl);
        command.addAll(provider.buildExtraArguments(repository));
        command.add("--no-lock");
        command.add("dump");
        command.add(snapshotId);
        command.add("/");

        ProcessBuilder pb = new ProcessBuilder(command);
        pb.environment().putAll(env);
        pb.redirectErrorStream(false);

        Process process;
        try {
            process = pb.start();
        } catch (Exception e) {
            throw new ResticCommandException("Failed to start restic dump: " + e.getMessage(), e);
        }
        // stderr must be drained, otherwise restic blocks once the pipe buffer is full and the
        // download hangs forever.
        StreamDrainer err = new StreamDrainer(process.getErrorStream(), "restic-dump-stderr-" + process.pid());
        return new ProcessInputStream(process, err, snapshotId);
    }

    private String executeCommand(ResticRepository repository, String... args) {
        ResticRepositoryProvider provider = getProvider(repository);
        Map<String, String> env = provider.buildEnvironment(repository);
        String repoUrl = provider.buildRepositoryUrl(repository);

        List<String> command = new ArrayList<>();
        command.add(resticBinary);
        command.add("-r");
        command.add(repoUrl);
        command.addAll(provider.buildExtraArguments(repository));
        command.addAll(Arrays.asList(args));

        log.debug("Executing restic command: {}", String.join(" ", command));

        ProcessBuilder pb = new ProcessBuilder(command);
        pb.environment().putAll(env);
        pb.redirectErrorStream(false);

        Process process = null;
        // Every process restic spawned (e.g. the ssh process of the SFTP backend) that we have
        // seen while restic was alive. Once restic exits, its children are reparented and no
        // longer reachable through process.toHandle().descendants(), so we remember them here.
        Set<ProcessHandle> knownDescendants = new LinkedHashSet<>();
        try {
            process = pb.start();

            // Drain stdout and stderr on background threads. If we read inline, the read blocks
            // until EOF and the timeout below is never reached: a hung restic/ssh process keeps
            // its stream open, so the read blocks forever and the process is never reaped.
            StreamDrainer out = new StreamDrainer(process.getInputStream(), "restic-stdout-" + process.pid());
            StreamDrainer err = new StreamDrainer(process.getErrorStream(), "restic-stderr-" + process.pid());

            boolean finished = waitForAndTrackDescendants(process, knownDescendants);
            if (!finished) {
                terminateProcessTree(process, knownDescendants);
                out.await(STREAM_JOIN_MILLIS);
                err.await(STREAM_JOIN_MILLIS);
                throw new ResticCommandTimeoutException(timeoutSeconds);
            }

            // restic normally waits for its ssh child, but after a crash or error an orphaned
            // child may survive. It would keep the inherited stdout/stderr pipes open (blocking
            // the drain threads forever) and hold an idle network session, so kill it.
            killLingering(knownDescendants);

            boolean outComplete = out.await(STREAM_JOIN_MILLIS);
            boolean errComplete = err.await(STREAM_JOIN_MILLIS);
            if (!errComplete) {
                log.warn("restic stderr (pid {}) still open after process exit; output may be truncated",
                        process.pid());
            }

            int exitCode = process.exitValue();
            String stderr = err.content();
            if (exitCode != 0) {
                // Log full details for operators/diagnostics.
                log.error("Restic command failed (exit code {}), stderr: {}", exitCode, stderr);

                // Build a sanitized, user-facing message without exposing raw stderr.
                String message;
                if (stderr.contains("unsupported repository version")) {
                    // Use a stable message key that can be localized/resolved in the UI layer.
                    message = "error.restic.unsupportedRepoVersion";
                } else {
                    message = "Restic command failed (exit code " + exitCode + ")";
                }

                throw new ResticCommandException(message, stderr);
            }

            if (!outComplete) {
                log.warn("restic stdout (pid {}) still open after process exit", process.pid());
                throw new ResticCommandException("Restic output incomplete: stdout still open after process exit");
            }
            return out.content();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ResticCommandException("Restic command interrupted", e);
        } catch (Exception e) {
            if (e instanceof ResticCommandException rce) {
                throw rce;
            }
            throw new ResticCommandException("Failed to execute restic command: " + e.getMessage(), e);
        } finally {
            // Safety net for unexpected exceptions / interruption: never leave restic running.
            if (process != null && process.isAlive()) {
                terminateProcessTree(process, knownDescendants);
            }
        }
    }

    /**
     * Waits up to {@link #timeoutSeconds} for the process to exit while periodically recording
     * its descendants, so that they can still be cleaned up after restic itself is gone.
     *
     * @return {@code true} if the process exited, {@code false} on timeout
     */
    private boolean waitForAndTrackDescendants(Process process, Set<ProcessHandle> knownDescendants)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(timeoutSeconds);
        while (true) {
            process.toHandle().descendants().forEach(knownDescendants::add);
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) {
                return false;
            }
            if (process.waitFor(Math.min(remaining, DESCENDANT_POLL_NANOS), TimeUnit.NANOSECONDS)) {
                return true;
            }
        }
    }

    /**
     * Terminates the process <em>and</em> every descendant. restic first gets a SIGTERM so it can
     * shut down its ssh session cleanly; whatever is still alive after the grace period is killed
     * forcibly (leaf-first, so the {@code ssh} grandchild goes before restic itself). A plain
     * {@link Process#destroyForcibly()} only signals the direct child; the SFTP backend's ssh
     * process is a grandchild and would otherwise be orphaned, holding an open network session.
     *
     * <p>The descendants are captured <em>before</em> restic is signalled: once restic exits,
     * its children are reparented and can no longer be found via the process handle.
     */
    private void terminateProcessTree(Process process, Collection<ProcessHandle> knownDescendants) {
        Set<ProcessHandle> tree = new LinkedHashSet<>(knownDescendants);
        process.toHandle().descendants().forEach(tree::add);

        if (process.isAlive()) {
            process.destroy();
            try {
                process.waitFor(TERMINATE_GRACE_SECONDS, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        killLingering(tree);
        process.destroyForcibly();
    }

    /** Forcibly kills every still-alive process of the given set, leaf-first (highest pid first). */
    private void killLingering(Collection<ProcessHandle> handles) {
        handles.stream()
                .filter(ProcessHandle::isAlive)
                .sorted(Comparator.reverseOrder())
                .forEach(h -> {
                    log.debug("Killing lingering restic child process {}", h.pid());
                    h.destroyForcibly();
                });
    }

    private ResticRepositoryProvider getProvider(ResticRepository repository) {
        String type = repository.getType().name();
        ResticRepositoryProvider provider = providers.get(type);
        if (provider == null) {
            throw new ProviderNotFoundException(type);
        }
        return provider;
    }

    /**
     * Reads a stream to EOF on a named daemon thread, so the calling thread is never blocked
     * waiting for the process to close its output. The content is only read through
     * {@link #content()}, which is thread-safe even if the drainer is still running.
     */
    static final class StreamDrainer {
        private final Thread thread;
        private final StringBuilder sink = new StringBuilder();

        StreamDrainer(InputStream in, String name) {
            thread = new Thread(() -> drain(in), name);
            thread.setDaemon(true);
            thread.start();
        }

        private void drain(InputStream in) {
            try (Reader reader = new InputStreamReader(in, StandardCharsets.UTF_8)) {
                char[] buffer = new char[8192];
                int n;
                while ((n = reader.read(buffer)) != -1) {
                    synchronized (sink) {
                        sink.append(buffer, 0, n);
                    }
                }
            } catch (IOException ignored) {
                // Process terminated before the stream was fully read; nothing to salvage.
            }
        }

        /** @return {@code true} if the stream reached EOF within the given time */
        boolean await(long millis) throws InterruptedException {
            thread.join(millis);
            return !thread.isAlive();
        }

        String content() {
            synchronized (sink) {
                return sink.toString();
            }
        }
    }

    /**
     * stdout of a {@code restic dump} process. Closing the stream (end of download or client
     * abort) terminates the restic process tree, so no restic/ssh process outlives the request.
     */
    private final class ProcessInputStream extends FilterInputStream {
        private final Process process;
        private final StreamDrainer err;
        private final String snapshotId;
        private boolean closed;

        ProcessInputStream(Process process, StreamDrainer err, String snapshotId) {
            super(process.getInputStream());
            this.process = process;
            this.err = err;
            this.snapshotId = snapshotId;
        }

        @Override
        public void close() throws IOException {
            if (closed) {
                return;
            }
            closed = true;
            try {
                super.close();
            } finally {
                try {
                    // After EOF restic exits on its own within moments; after a client abort it
                    // gets SIGPIPE on its next write. Give it a short chance before signalling.
                    process.waitFor(1, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                if (process.isAlive()) {
                    // Download aborted (or stream closed early): stop restic and its ssh child.
                    terminateProcessTree(process, List.of());
                } else if (process.exitValue() != 0) {
                    try {
                        err.await(STREAM_JOIN_MILLIS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    log.error("restic dump of snapshot {} failed (exit code {}), stderr: {}",
                            snapshotId, process.exitValue(), err.content());
                }
            }
        }
    }
}
