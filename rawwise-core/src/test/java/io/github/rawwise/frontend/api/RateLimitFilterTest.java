package io.github.rawwise.frontend.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.common.util.concurrent.RateLimiter;
import io.javalin.Javalin;
import io.javalin.testtools.JavalinTest;
import org.junit.jupiter.api.Test;

class RateLimitFilterTest {

    @Test
    void allowsRequestUnderLimit() {
        RateLimitFilter filter = new RateLimitFilter(100, 100);
        Javalin app = Javalin.create().before(filter).get("/api/test", ctx -> ctx.result("ok"));

        JavalinTest.test(
                app,
                (server, client) -> {
                    var response = client.get("/api/test");
                    assertThat(response.code()).isEqualTo(200);
                });
    }

    @Test
    void rejectsGlobalLimitWithJsonErrorResponse() throws Exception {
        var filter = new RateLimitFilter(1, 100);
        var limiter = mock(RateLimiter.class);
        when(limiter.tryAcquire()).thenReturn(false);
        inject(filter, "globalLimiter", limiter);
        Javalin app = Javalin.create().before(filter).get("/api/test", ctx -> ctx.result("ok"));

        JavalinTest.test(
                app,
                (server, client) -> {
                    var response = client.get("/api/test");
                    assertThat(response.code()).isEqualTo(429);
                    String body = response.body().string();
                    assertThat(body).contains("error");
                    assertThat(body).contains("Too Many Requests");
                    assertThat(body).contains("global");
                });
    }

    @Test
    void rejectsPerIpLimitAtHandlerLevel() throws Exception {
        var filter = new RateLimitFilter(1000, 1);
        var global = mock(RateLimiter.class);
        when(global.tryAcquire()).thenReturn(true);
        inject(filter, "globalLimiter", global);
        var perIp = mock(RateLimiter.class);
        when(perIp.tryAcquire()).thenReturn(false);
        ipLimiters(filter).put("10.0.0.7", perIp);
        var context = mock(io.javalin.http.Context.class);
        when(context.path()).thenReturn("/api/test");
        when(context.ip()).thenReturn("10.0.0.7");

        org.assertj.core.api.Assertions.assertThatThrownBy(() -> filter.handle(context))
                .isInstanceOf(io.javalin.http.HttpResponseException.class)
                .hasMessageContaining("Too Many Requests")
                .hasMessageContaining("per-ip");
    }

    @Test
    void skipsAdminPaths() {
        RateLimitFilter filter = new RateLimitFilter(1, 1);
        Javalin app =
                Javalin.create()
                        .before(filter)
                        .get("/api/admin/security-status", ctx -> ctx.result("ok"))
                        .get("/api/test", ctx -> ctx.result("ok"));

        JavalinTest.test(
                app,
                (server, client) -> {
                    var adminResponse = client.get("/api/admin/security-status");
                    assertThat(adminResponse.code()).isEqualTo(200);
                });
    }

    @Test
    void rejectedRequestThrows429WithoutDependingOnNetworkTiming() throws Exception {
        var filter = new RateLimitFilter(1, 100);
        var limiter = mock(RateLimiter.class);
        when(limiter.tryAcquire()).thenReturn(false);
        inject(filter, "globalLimiter", limiter);
        var context = mock(io.javalin.http.Context.class);
        when(context.path()).thenReturn("/api/test");
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> filter.handle(context))
                .isInstanceOf(io.javalin.http.HttpResponseException.class)
                .hasMessageContaining("Too Many Requests");
    }

    private static void inject(RateLimitFilter filter, String name, Object value) throws Exception {
        var field = RateLimitFilter.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(filter, value);
    }

    @SuppressWarnings("unchecked")
    private static com.github.benmanes.caffeine.cache.Cache<String, RateLimiter> ipLimiters(
            RateLimitFilter filter) throws Exception {
        var field = RateLimitFilter.class.getDeclaredField("ipLimiters");
        field.setAccessible(true);
        return (com.github.benmanes.caffeine.cache.Cache<String, RateLimiter>) field.get(filter);
    }
}
