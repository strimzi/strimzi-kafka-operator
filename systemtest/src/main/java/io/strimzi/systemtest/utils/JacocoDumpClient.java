/*
 * Copyright Strimzi authors.
 * License: Apache License 2.0 (see the file LICENSE or http://apache.org/licenses/LICENSE-2.0.html).
 */
package io.strimzi.systemtest.utils;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.jacoco.core.runtime.RemoteControlReader;
import org.jacoco.core.runtime.RemoteControlWriter;
import org.jacoco.core.tools.ExecFileLoader;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.file.Path;

/**
 * Dumps the coverage data from a JaCoCo agent running in {@code tcpserver} mode. It uses the same protocol as JaCoCo's
 * {@code ExecDumpClient}, but with connect and read timeouts, so a stalled port-forward can never block the test cleanup.
 */
final class JacocoDumpClient {
    private static final Logger LOGGER = LogManager.getLogger(JacocoDumpClient.class);

    private static final int ATTEMPTS = 3;
    private static final long RETRY_DELAY_MS = 1_000;
    private static final int CONNECT_TIMEOUT_MS = 10_000;
    private static final int READ_TIMEOUT_MS = 60_000;

    private JacocoDumpClient() { }

    /**
     * Dumps the coverage data (without resetting it in the agent) and writes it to the file.
     *
     * @param localPort     Local port forwarded to the agent
     * @param file          File to write the coverage data to
     *
     * @throws IOException  when all attempts to dump the data failed
     */
    static void dumpToFile(int localPort, Path file) throws IOException {
        dumpWithRetries(localPort).save(file.toFile(), false);
    }

    private static ExecFileLoader dumpWithRetries(int localPort) throws IOException {
        IOException lastException = null;

        for (int attempt = 1; attempt <= ATTEMPTS; attempt++) {
            try {
                return dump(localPort);
            } catch (IOException e) {
                lastException = e;
                LOGGER.debug("Coverage: dump attempt {}/{} failed: {}", attempt, ATTEMPTS, e.getMessage());

                if (attempt < ATTEMPTS) {
                    try {
                        Thread.sleep(RETRY_DELAY_MS);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        throw new InterruptedIOException("Interrupted while waiting to retry the coverage dump");
                    }
                }
            }
        }

        throw lastException;
    }

    private static ExecFileLoader dump(int localPort) throws IOException {
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(InetAddress.getLoopbackAddress(), localPort), CONNECT_TIMEOUT_MS);
            socket.setSoTimeout(READ_TIMEOUT_MS);

            ExecFileLoader loader = new ExecFileLoader();
            RemoteControlWriter writer = new RemoteControlWriter(socket.getOutputStream());
            RemoteControlReader reader = new RemoteControlReader(new BufferedInputStream(socket.getInputStream()));
            reader.setSessionInfoVisitor(loader.getSessionInfoStore());
            reader.setExecutionDataVisitor(loader.getExecutionDataStore());

            // Never reset: the data of the JVM keeps growing, so all dumps can be merged and repeated dumps are harmless
            writer.visitDumpCommand(true, false);
            if (!reader.read()) {
                throw new IOException("Socket closed unexpectedly");
            }

            return loader;
        }
    }
}
