package io.github.rawwise.backend.routing;

import static java.nio.charset.StandardCharsets.UTF_8;

import io.github.rawwise.metastore.Mutation;
import io.github.rawwise.metastore.Precondition;
import java.util.Objects;
import java.util.UUID;

/** Durable fence for the Spark driver's routing table; not a leader election mechanism. */
public record AuthoritativeRouteVersion(UUID generation, long revision) {
    public AuthoritativeRouteVersion {
        Objects.requireNonNull(generation);
        if (revision < 0) throw new IllegalArgumentException("Negative route revision");
    }

    public static byte[] key() {
        return "/routing/spark_driver/version".getBytes(UTF_8);
    }

    public byte[] bytes() {
        return (generation + ":" + revision).getBytes(UTF_8);
    }

    public Precondition.ValueEquals condition() {
        return new Precondition.ValueEquals(key(), bytes());
    }

    Mutation.Put mutation() {
        return new Mutation.Put(key(), bytes());
    }

    AuthoritativeRouteVersion next() {
        return new AuthoritativeRouteVersion(generation, Math.incrementExact(revision));
    }
}
