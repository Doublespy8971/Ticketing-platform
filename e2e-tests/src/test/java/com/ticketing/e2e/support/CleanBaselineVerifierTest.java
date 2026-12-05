package com.ticketing.e2e.support;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.Instant;
import java.util.UUID;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CleanBaselineVerifierTest {

    @ParameterizedTest
    @EnumSource(E2EConfig.BackendType.class)
    void emptyDatabasePasses(E2EConfig.BackendType backend) {
        Db.InMemoryStore store = new Db.InMemoryStore();
        assertThatCode(() -> CleanBaselineVerifier.verifyCleanBaseline(Db.inMemory(store), backend))
                .doesNotThrowAnyException();
    }

    @ParameterizedTest
    @EnumSource(E2EConfig.BackendType.class)
    void leftoverEventsAndSeatsAreAllowed(E2EConfig.BackendType backend) {
        Db.InMemoryStore store = new Db.InMemoryStore();
        UUID eventId = UUID.randomUUID();
        store.events.add(new Db.EventRow(eventId, "Old Event", "ON_SALE", Instant.now()));
        store.seats.add(new Db.SeatRow(
                UUID.randomUUID(), eventId, "A", "1", "1", 5000L, "USD", "AVAILABLE", 0L));

        assertThatCode(() -> CleanBaselineVerifier.verifyCleanBaseline(Db.inMemory(store), backend))
                .doesNotThrowAnyException();
    }

    @Test
    void eachTableTriggersFailureWithCountsAndResetCommandForBothBackends() {
        Instant now = Instant.now();
        UUID id = UUID.randomUUID();

        assertTableTriggersFailure("inventory_db.reservations", store -> store.reservations.add(
                new Db.ReservationRow(id, id, id, "CONFIRMED", 1000L, "USD", now, now, now, null, null)));

        assertTableTriggersFailure("inventory_db.reservation_items", store -> store.reservationItems.add(
                new Db.ReservationItemRow(id, id, id, id, 1000L, "CONFIRMED")));

        assertTableTriggersFailure("inventory_db.outbox_events", store -> store.inventoryOutbox.add(
                new Db.OutboxRow("inventory_db", id, "RESERVATION", id, "inventory.events",
                        "inventory.seat.reserved", id, 1, "{}", now, now)));

        assertTableTriggersFailure("order_db.orders", store -> store.orders.add(
                new Db.OrderRow(id, id, id, id, "CONFIRMED", 1000L, "USD", "tok_success", id,
                        null, now, now, now, now, null, null, now)));

        assertTableTriggersFailure("order_db.order_items", store -> store.orderItems.add(
                new Db.OrderItemRow(id, id, id, 1000L)));

        assertTableTriggersFailure("order_db.outbox_events", store -> store.orderOutbox.add(
                new Db.OutboxRow("order_db", id, "ORDER", id, "order.events",
                        "order.confirmed", id, 1, "{}", now, now)));

        assertTableTriggersFailure("payment_db.payments", store -> store.payments.add(
                new Db.PaymentRow(id, id, id, id, 1000L, "USD", "tok_success", "SUCCEEDED",
                        "prov-1", null, null, null, now, now, null, null)));

        assertTableTriggersFailure("payment_db.outbox_events", store -> store.paymentOutbox.add(
                new Db.OutboxRow("payment_db", id, "PAYMENT", id, "payment.events",
                        "payment.succeeded", id, 1, "{}", now, now)));
    }

    private static void assertTableTriggersFailure(String expectedTable, Consumer<Db.InMemoryStore> populator) {
        for (E2EConfig.BackendType backend : E2EConfig.BackendType.values()) {
            Db.InMemoryStore store = new Db.InMemoryStore();
            populator.accept(store);

            String expectedReset = backend == E2EConfig.BackendType.K8S
                    ? "make k8s-down && make k8s-up && make k8s-forward"
                    : "make stack-reset";

            assertThatThrownBy(() -> CleanBaselineVerifier.verifyCleanBaseline(Db.inMemory(store), backend))
                    .isInstanceOf(AssertionError.class)
                    .hasMessageContaining("Dirty stack detected before E2E suite start!")
                    .hasMessageContaining(expectedTable + ": 1")
                    .hasMessageContaining(expectedReset);
        }
    }
}
