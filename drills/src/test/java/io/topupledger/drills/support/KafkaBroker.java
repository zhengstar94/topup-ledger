package io.topupledger.drills.support;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.TopicDescription;

/**
 * Stops and starts the real Kafka broker container. It talks to the Docker Engine API over the
 * Docker socket (the same thing "docker stop" / "docker start" do); nothing is simulated.
 */
public final class KafkaBroker {

    private KafkaBroker() {}

    /** docker stop: the broker process ends, its listener is gone. */
    public static String stop() {
        return engine("POST", "/containers/" + container() + "/stop?t=10");
    }

    /** docker start of the same container: same broker ID, same log directory, same topics. */
    public static String start() {
        return engine("POST", "/containers/" + container() + "/start");
    }

    /** "running", "exited", ... as the Docker engine reports it. */
    public static String state() {
        String json = engine("GET", "/containers/" + container() + "/json");
        try {
            return Http.MAPPER.readTree(json.substring(json.indexOf('{'), json.lastIndexOf('}') + 1))
                    .get("State").get("Status").asText();
        } catch (Exception e) {
            throw new IllegalStateException("Cannot read the container state from: " + json, e);
        }
    }

    /** Null if a TCP connection to the broker listener can be opened, otherwise why it cannot. */
    public static String connectError() {
        String[] hostPort = DrillConfig.KAFKA_BOOTSTRAP.split(":");
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(hostPort[0], Integer.parseInt(hostPort[1])), 1500);
            return null;
        } catch (Exception e) {
            return e.getClass().getSimpleName() + ": " + e.getMessage();
        }
    }

    /** True once the broker answers and every partition of the topic has a leader again. */
    public static boolean topicReady(String topic) {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, DrillConfig.KAFKA_BOOTSTRAP);
        props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 2000);
        props.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 3000);
        try (AdminClient admin = AdminClient.create(props)) {
            Map<String, TopicDescription> d = admin.describeTopics(List.of(topic)).allTopicNames()
                    .get(4, TimeUnit.SECONDS);
            return d.get(topic).partitions().stream().allMatch(p -> p.leader() != null && !p.leader().isEmpty());
        } catch (Exception e) {
            return false;
        }
    }

    private static String container() {
        if (DrillConfig.KAFKA_CONTAINER.isBlank()) {
            throw new IllegalStateException("DRILL_KAFKA_CONTAINER is not set; run this drill through scripts/drill.sh");
        }
        return DrillConfig.KAFKA_CONTAINER;
    }

    private static String engine(String method, String path) {
        try {
            Process p = new ProcessBuilder("curl", "-sS", "--max-time", "60", "--unix-socket",
                    DrillConfig.DOCKER_SOCKET, "-X", method, "-w", "\nHTTP %{http_code}", "http://docker" + path)
                    .redirectErrorStream(true).start();
            StringBuilder out = new StringBuilder();
            try (BufferedReader r = new BufferedReader(new InputStreamReader(p.getInputStream(),
                    StandardCharsets.UTF_8))) {
                for (String line; (line = r.readLine()) != null; ) {
                    out.append(line).append('\n');
                }
            }
            int exit = p.waitFor();
            String text = out.toString().trim();
            String status = text.substring(text.lastIndexOf("HTTP ") + 5).trim();
            // 204 done, 304 already in that state, 200 for reads
            if (exit != 0 || !(status.equals("204") || status.equals("304") || status.equals("200"))) {
                throw new IllegalStateException("Docker engine " + method + " " + path + " failed: " + text);
            }
            return text;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        } catch (java.io.IOException e) {
            throw new IllegalStateException(e);
        }
    }
}
