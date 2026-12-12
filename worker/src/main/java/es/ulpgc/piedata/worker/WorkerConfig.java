package es.ulpgc.piedata.worker;

import es.ulpgc.piedata.common.config.AppConfig;
import es.ulpgc.piedata.common.config.ConfigException;
import es.ulpgc.piedata.worker.roles.Role;

import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.NetworkInterface;
import java.net.SocketException;
import java.net.UnknownHostException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.UUID;

/**
 * Typed view of {@code worker.properties} after the four {@link AppConfig} layers.
 * Everything that differs between two workers (roles, identity, ports, cluster members) is
 * configuration, so the same {@code worker.jar} runs every role on every machine.
 */
public record WorkerConfig(
        AppConfig raw,
        Set<Role> roles,
        String nodeId,
        String workerId,
        Design design,
        String bindHost,
        int httpPort,
        String advertiseHost,
        String clusterName,
        String hzInterface,
        int hzPort,
        int hzPortCount,
        List<String> hzMembers,
        int hzJoinWaitSeconds,
        Path dataDir
) {

    public static final String DEFAULTS = "worker.properties";

    /** Compared designs (docs/INDEX.md). */
    public enum Design { A, B }

    public static WorkerConfig load() {
        return from(AppConfig.load(DEFAULTS));
    }

    public static WorkerConfig from(AppConfig c) {
        backupCount(c);   // fail at start-up, not when the first map is created
        if (!c.get("consul.agent.url", "").isEmpty()) {
            positive(c, "consul.registration.timeout.s");
        }
        String advertise = orDefault(c.get("advertise.host", ""), WorkerConfig::firstSiteAddress);
        String hzInterface = orDefault(c.get("hz.interface", ""), () -> advertise);
        return new WorkerConfig(
                c,
                parseRoles(c.get("worker.roles")),
                orDefault(c.get("node.id", ""), WorkerConfig::hostName),
                orDefault(c.get("worker.id", ""), () -> UUID.randomUUID().toString()),
                parseDesign(c.get("design")),
                c.get("server.bind"),
                port(c, "server.port"),
                advertise,
                c.get("hz.cluster.name"),
                hzInterface,
                port(c, "hz.port"),
                positive(c, "hz.port.count"),
                parseList(c.get("hz.members")),
                positive(c, "hz.join.wait.s"),
                c.getPath("data.dir"));
    }

    /** {@code "crawl, Search"} -> {CRAWL, SEARCH}; empty or unknown names are rejected. */
    static Set<Role> parseRoles(String value) {
        Set<Role> roles = EnumSet.noneOf(Role.class);
        for (String name : parseList(value)) {
            roles.add(Role.parse(name));
        }
        if (roles.isEmpty()) {
            throw new ConfigException("worker.roles must name at least one of " + Role.names());
        }
        return Collections.unmodifiableSet(roles);
    }

    static Design parseDesign(String value) {
        try {
            return Design.valueOf(value.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new ConfigException("design must be A or B, got '" + value + "'");
        }
    }

    static List<String> parseList(String value) {
        List<String> out = new ArrayList<>();
        for (String part : value.split(",")) {
            if (!part.isBlank()) {
                out.add(part.trim());
            }
        }
        return List.copyOf(out);
    }

    /** Synchronous backups of every Hazelcast map ({@code hz.backup.count}, 1..6). */
    public int hzBackupCount() {
        return backupCount(raw);
    }

    /** Total time available for the worker to register with Consul during startup. */
    public int consulRegistrationTimeoutSeconds() {
        return positive(raw, "consul.registration.timeout.s");
    }

    static int backupCount(AppConfig c) {
        int v = c.getInt("hz.backup.count", 1);
        if (v < 1 || v > 6) {
            throw new ConfigException("hz.backup.count must be between 1 and 6, got " + v);
        }
        return v;
    }

    /** Roles as the comma-separated lower-case list used in logs, Consul tags and /status. */
    public String rolesText() {
        return String.join(",", roles.stream().map(Role::id).toList());
    }

    private static int port(AppConfig c, String key) {
        int p = c.getInt(key);
        if (p < 0 || p > 65535) {
            throw new ConfigException(key + " must be between 0 and 65535, got " + p);
        }
        return p;
    }

    private static int positive(AppConfig c, String key) {
        int v = c.getInt(key);
        if (v <= 0) {
            throw new ConfigException(key + " must be positive, got " + v);
        }
        return v;
    }

    private static String orDefault(String value, java.util.function.Supplier<String> fallback) {
        return value == null || value.isBlank() ? fallback.get() : value;
    }

    static String hostName() {
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (UnknownHostException e) {
            String env = System.getenv("HOSTNAME");
            return env == null || env.isBlank() ? "unknown-host" : env;
        }
    }

    /** First IPv4 address of an interface that is up and not loopback; 127.0.0.1 if none. */
    static String firstSiteAddress() {
        try {
            for (NetworkInterface ni : Collections.list(NetworkInterface.getNetworkInterfaces())) {
                if (!ni.isUp() || ni.isLoopback() || ni.isVirtual()) {
                    continue;
                }
                for (InetAddress a : Collections.list(ni.getInetAddresses())) {
                    if (a instanceof Inet4Address && !a.isLoopbackAddress() && !a.isLinkLocalAddress()) {
                        return a.getHostAddress();
                    }
                }
            }
        } catch (SocketException e) {
            // fall through
        }
        return "127.0.0.1";
    }
}
