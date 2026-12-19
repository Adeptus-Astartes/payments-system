package com.squarebeam.payments.provider;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;

import static java.nio.charset.StandardCharsets.UTF_8;

final class StripeTestServer implements AutoCloseable {
    private static final JsonMapper JSON = JsonMapper.builder().build();
    private final HttpServer server;
    private final UUID payment;
    private final UUID order;
    final String intentId;
    record Create(String key, String parameters) {}
    record Saved(String parameters, int code, String body) {}
    final List<Create> creates = new CopyOnWriteArrayList<>();
    final Map<String, Saved> saved = new ConcurrentHashMap<>();
    volatile String account = "acct_test";
    volatile String status = "requires_payment_method";
    volatile int createCode = 200;
    volatile int retrieveCode = 200;
    volatile boolean disconnect;
    volatile boolean loseCancellation;
    volatile boolean captureDuringCancellation;
    final List<String> cancellations = new CopyOnWriteArrayList<>();
    volatile Consumer<ObjectNode> change = intent -> {};

    StripeTestServer(UUID payment, UUID order) throws IOException {
        this.payment = payment;
        this.order = order;
        intentId = "pi_" + payment.toString().replace("-", "");
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/", this::handle);
        server.start();
    }

    StripeSandbox client() {
        return new StripeSandbox("sk_test_mock", "acct_test", URI.create("http://127.0.0.1:" + server.getAddress().getPort()));
    }

    private String intent(String id) {
        var result = JSON.createObjectNode();
        result.put("id", id).put("livemode", false).put("amount", 4900).put("currency", "usd")
                .put("status", status).put("client_secret", id + "_secret_example").put("amount_received", 4900);
        result.putObject("metadata").put("paymentId", payment.toString()).put("orderId", order.toString());
        result.putObject("latest_charge").put("amount", 4900).put("currency", "usd").put("livemode", false)
                .put("payment_intent", id).put("amount_captured", 4900).put("amount_refunded", 0)
                .put("status", "succeeded").put("refunded", false).put("paid", true)
                .put("captured", true).put("disputed", false);
        change.accept(result);
        return result.toString();
    }

    private void handle(HttpExchange exchange) throws IOException {
        try (exchange) {
            String path = exchange.getRequestURI().getPath();
            if (path.equals("/v1/account")) {
                respond(exchange, 200, JSON.createObjectNode().put("id", account).toString(), false);
            } else if (path.equals("/v1/payment_intents") && exchange.getRequestMethod().equals("POST")) {
                create(exchange);
            } else if (path.equals("/v1/payment_intents/" + intentId)
                    && "expand[]=latest_charge".equals(exchange.getRequestURI().getQuery())) {
                respond(exchange, retrieveCode, intent(intentId), disconnect);
            } else if (path.equals("/v1/payment_intents/" + intentId + "/cancel")
                    && exchange.getRequestMethod().equals("POST")) {
                cancellations.add(exchange.getRequestHeaders().getFirst("Idempotency-Key"));
                status = captureDuringCancellation ? "succeeded" : "canceled";
                respond(exchange, captureDuringCancellation ? 400 : 200, intent(intentId), loseCancellation);
            } else if (path.equals("/v1/charges")) {
                boolean more = !exchange.getRequestURI().getQuery().contains("starting_after=ch_first");
                respond(exchange, 200, """
                        {"has_more":%s,"data":[{"id":"%s","livemode":false,"captured":true,
                         "payment_intent":"%s","amount_captured":4900,"currency":"usd"}]}
                        """.formatted(more, more ? "ch_first" : "ch_last", intentId), false);
            } else {
                respond(exchange, 404, "{}", false);
            }
        }
    }

    private void create(HttpExchange exchange) throws IOException {
        String key = exchange.getRequestHeaders().getFirst("Idempotency-Key");
        String params = new String(exchange.getRequestBody().readAllBytes(), UTF_8);
        creates.add(new Create(key, params));
        if (key == null || createCode == 409 || createCode == 429) {
            respond(exchange, key == null ? 400 : createCode, "{}", false);
            return;
        }
        // Persist the result before delivery. A new key would create another provider object.
        Saved result = saved.computeIfAbsent(key, ignored -> new Saved(params, createCode,
                createCode == 200 ? intent(saved.isEmpty() ? intentId : "pi_duplicate") : "{}"));
        if (!params.equals(result.parameters())) {
            respond(exchange, 400, "{}", false);
            return;
        }
        respond(exchange, result.code(), result.body(), disconnect);
    }

    private void respond(HttpExchange exchange, int code, String body, boolean truncate) throws IOException {
        byte[] bytes = body.getBytes(UTF_8);
        if (truncate) exchange.getResponseHeaders().set("Connection", "close");
        exchange.sendResponseHeaders(code, bytes.length);
        exchange.getResponseBody().write(bytes, 0, truncate ? bytes.length / 2 : bytes.length);
        // Closing with a short fixed-length body makes HttpClient see an actual transport failure.
    }

    @Override public void close() { server.stop(0); }
}
