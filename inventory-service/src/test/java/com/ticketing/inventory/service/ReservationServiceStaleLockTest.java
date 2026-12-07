package com.ticketing.inventory.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.ticketing.common.error.ConflictException;
import com.ticketing.common.error.ErrorCode;
import com.ticketing.inventory.api.dto.CreateReservationRequest;
import com.ticketing.inventory.domain.EventRecord;
import com.ticketing.inventory.domain.EventRepository;
import com.ticketing.inventory.domain.ReservationRepository;
import com.ticketing.inventory.domain.SeatRecord;
import com.ticketing.inventory.domain.SeatRepository;
import com.ticketing.inventory.idempotency.IdempotencyKeyRepository;
import com.ticketing.inventory.redis.HoldOutcome;
import com.ticketing.inventory.redis.RedisKeys;
import com.ticketing.inventory.redis.RedisRewarmService;
import com.ticketing.inventory.redis.RedisSeatGate;
import com.ticketing.inventory.redis.RedisUnavailableException;
import com.ticketing.outbox.OutboxWriter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.SimpleTransactionStatus;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ReservationServiceStaleLockTest {

    private static final Instant FIXED_NOW = Instant.parse("2026-12-05T20:32:39Z");

    private EventRepository eventRepository;
    private SeatRepository seatRepository;
    private ReservationRepository reservationRepository;
    private IdempotencyKeyRepository idempotencyKeyRepository;
    private RedisSeatGate redisSeatGate;
    private RedisRewarmService redisRewarmService;
    private OutboxWriter outboxWriter;
    private MeterRegistry meterRegistry;
    private ReservationService reservationService;

    private UUID userId;
    private UUID idempotencyKey;
    private UUID eventId;
    private UUID seatId;
    private UUID staleHolderId;

    @BeforeEach
    void setUp() {
        eventRepository = mock(EventRepository.class);
        seatRepository = mock(SeatRepository.class);
        reservationRepository = mock(ReservationRepository.class);
        idempotencyKeyRepository = mock(IdempotencyKeyRepository.class);
        redisSeatGate = mock(RedisSeatGate.class);
        redisRewarmService = mock(RedisRewarmService.class);
        outboxWriter = mock(OutboxWriter.class);
        meterRegistry = new SimpleMeterRegistry();

        PlatformTransactionManager txManager = mock(PlatformTransactionManager.class);
        when(txManager.getTransaction(any(TransactionDefinition.class))).thenReturn(new SimpleTransactionStatus());

        StaticListableBeanFactory beanFactory = new StaticListableBeanFactory();
        beanFactory.addBean("meterRegistry", meterRegistry);

        reservationService = new ReservationService(
                eventRepository,
                seatRepository,
                reservationRepository,
                idempotencyKeyRepository,
                redisSeatGate,
                redisRewarmService,
                outboxWriter,
                txManager,
                new ObjectMapper().findAndRegisterModules(),
                Clock.fixed(FIXED_NOW, ZoneOffset.UTC),
                beanFactory.getBeanProvider(MeterRegistry.class),
                600L
        );

        userId = UUID.randomUUID();
        idempotencyKey = UUID.randomUUID();
        eventId = UUID.randomUUID();
        seatId = UUID.randomUUID();
        staleHolderId = UUID.randomUUID();

        when(idempotencyKeyRepository.tryClaim(eq(userId), eq(idempotencyKey), anyString(), anyString()))
                .thenReturn(Optional.of(FIXED_NOW));
        when(eventRepository.findById(eventId)).thenReturn(Optional.of(new EventRecord(
                eventId, "Test Concert", "Arena",
                FIXED_NOW.plusSeconds(86400), FIXED_NOW.minusSeconds(60),
                "ON_SALE", FIXED_NOW.minusSeconds(120), FIXED_NOW.minusSeconds(60)
        )));
        when(seatRepository.findByEventIdAndSeatIds(eq(eventId), anyCollection())).thenReturn(List.of(new SeatRecord(
                seatId, eventId, "A", "1", "1", 20_000L, "USD",
                "AVAILABLE", 2L, FIXED_NOW.minusSeconds(120), FIXED_NOW
        )));
        when(seatRepository.holdAvailableSeats(eq(eventId), eq(List.of(seatId)))).thenReturn(1);
        when(reservationRepository.insertHeldReservationWithDbClock(
                any(UUID.class), eq(eventId), eq(userId), eq(20_000L), eq("USD"), eq(600L)))
                .thenReturn(new ReservationRepository.ReservationTimestamps(FIXED_NOW, FIXED_NOW.plusSeconds(600)));
    }

    @Test
    void staleExpiredHolderWithAvailableSeat_reconcilesCasReleaseAndRetriesTo201() {
        when(redisSeatGate.hold(eq(eventId), eq(List.of(seatId)), any(UUID.class), eq(FIXED_NOW.toEpochMilli())))
                .thenReturn(HoldOutcome.SEAT_TAKEN, HoldOutcome.HELD);
        when(redisSeatGate.getSeatHolders(eventId, List.of(seatId)))
                .thenReturn(Map.of(seatId, staleHolderId.toString()));
        when(reservationRepository.findStatusesByIds(anyCollection()))
                .thenReturn(Map.of(staleHolderId, "EXPIRED"));
        when(redisSeatGate.release(eventId, List.of(seatId), staleHolderId)).thenReturn(1L);

        ReservationService.HoldExecutionResult result = reservationService.createReservation(
                userId, idempotencyKey, new CreateReservationRequest(eventId, List.of(seatId)));

        assertThat(result.httpStatus()).isEqualTo(201);
        verify(redisSeatGate, times(1)).release(eventId, List.of(seatId), staleHolderId);
        verify(redisSeatGate, times(2)).hold(eq(eventId), eq(List.of(seatId)), any(UUID.class), anyLong());
        assertThat(meterRegistry.get("inventory_redis_stale_lock_reconciled_total")
                .tag("service", "inventory-service").counter().count()).isEqualTo(1.0);
    }

    @Test
    void staleReleasedHolderWithAvailableSeat_reconcilesCasReleaseAndRetriesTo201() {
        when(redisSeatGate.hold(eq(eventId), eq(List.of(seatId)), any(UUID.class), eq(FIXED_NOW.toEpochMilli())))
                .thenReturn(HoldOutcome.SEAT_TAKEN, HoldOutcome.HELD);
        when(redisSeatGate.getSeatHolders(eventId, List.of(seatId)))
                .thenReturn(Map.of(seatId, staleHolderId.toString()));
        when(reservationRepository.findStatusesByIds(anyCollection()))
                .thenReturn(Map.of(staleHolderId, "RELEASED"));
        when(redisSeatGate.release(eventId, List.of(seatId), staleHolderId)).thenReturn(1L);

        ReservationService.HoldExecutionResult result = reservationService.createReservation(
                userId, idempotencyKey, new CreateReservationRequest(eventId, List.of(seatId)));

        assertThat(result.httpStatus()).isEqualTo(201);
        verify(redisSeatGate, times(1)).release(eventId, List.of(seatId), staleHolderId);
        assertThat(meterRegistry.get("inventory_redis_stale_lock_reconciled_total")
                .tag("service", "inventory-service").counter().count()).isEqualTo(1.0);
    }

    @Test
    void activeHeldHolderInPostgres_doesNotReleaseAndThrows409() {
        when(redisSeatGate.hold(eq(eventId), eq(List.of(seatId)), any(UUID.class), eq(FIXED_NOW.toEpochMilli())))
                .thenReturn(HoldOutcome.SEAT_TAKEN);
        when(redisSeatGate.getSeatHolders(eventId, List.of(seatId)))
                .thenReturn(Map.of(seatId, staleHolderId.toString()));
        when(reservationRepository.findStatusesByIds(anyCollection()))
                .thenReturn(Map.of(staleHolderId, "HELD"));

        assertThatThrownBy(() -> reservationService.createReservation(
                userId, idempotencyKey, new CreateReservationRequest(eventId, List.of(seatId))))
                .isInstanceOf(ConflictException.class)
                .satisfies(ex -> assertThat(((ConflictException) ex).errorCode()).isEqualTo(ErrorCode.SEAT_ALREADY_TAKEN));

        verify(redisSeatGate, never()).release(any(), any(), any());
        verify(redisSeatGate, times(1)).hold(eq(eventId), eq(List.of(seatId)), any(UUID.class), anyLong());
    }

    @Test
    void inFlightHolderMissingFromPostgres_doesNotReleaseAndThrows409() {
        when(redisSeatGate.hold(eq(eventId), eq(List.of(seatId)), any(UUID.class), eq(FIXED_NOW.toEpochMilli())))
                .thenReturn(HoldOutcome.SEAT_TAKEN);
        when(redisSeatGate.getSeatHolders(eventId, List.of(seatId)))
                .thenReturn(Map.of(seatId, staleHolderId.toString()));
        when(reservationRepository.findStatusesByIds(anyCollection())).thenReturn(Map.of());

        assertThatThrownBy(() -> reservationService.createReservation(
                userId, idempotencyKey, new CreateReservationRequest(eventId, List.of(seatId))))
                .isInstanceOf(ConflictException.class)
                .satisfies(ex -> assertThat(((ConflictException) ex).errorCode()).isEqualTo(ErrorCode.SEAT_ALREADY_TAKEN));

        verify(redisSeatGate, never()).release(any(), any(), any());
        verify(redisSeatGate, times(1)).hold(eq(eventId), eq(List.of(seatId)), any(UUID.class), anyLong());
    }

    @Test
    void soldMarkerInRedis_doesNotReleaseAndThrows409() {
        when(redisSeatGate.hold(eq(eventId), eq(List.of(seatId)), any(UUID.class), eq(FIXED_NOW.toEpochMilli())))
                .thenReturn(HoldOutcome.SEAT_TAKEN);
        when(redisSeatGate.getSeatHolders(eventId, List.of(seatId)))
                .thenReturn(Map.of(seatId, RedisKeys.SOLD_MARKER));

        assertThatThrownBy(() -> reservationService.createReservation(
                userId, idempotencyKey, new CreateReservationRequest(eventId, List.of(seatId))))
                .isInstanceOf(ConflictException.class)
                .satisfies(ex -> assertThat(((ConflictException) ex).errorCode()).isEqualTo(ErrorCode.SEAT_ALREADY_TAKEN));

        verify(reservationRepository, never()).findStatusesByIds(anyCollection());
        verify(redisSeatGate, never()).release(any(), any(), any());
        verify(redisSeatGate, times(1)).hold(eq(eventId), eq(List.of(seatId)), any(UUID.class), anyLong());
    }

    @Test
    void staleLockReleasedButRetryStillSeatTaken_throws409WithoutInfiniteRetry() {
        when(redisSeatGate.hold(eq(eventId), eq(List.of(seatId)), any(UUID.class), eq(FIXED_NOW.toEpochMilli())))
                .thenReturn(HoldOutcome.SEAT_TAKEN, HoldOutcome.SEAT_TAKEN);
        when(redisSeatGate.getSeatHolders(eventId, List.of(seatId)))
                .thenReturn(Map.of(seatId, staleHolderId.toString()));
        when(reservationRepository.findStatusesByIds(anyCollection()))
                .thenReturn(Map.of(staleHolderId, "EXPIRED"));
        when(redisSeatGate.release(eventId, List.of(seatId), staleHolderId)).thenReturn(1L);

        assertThatThrownBy(() -> reservationService.createReservation(
                userId, idempotencyKey, new CreateReservationRequest(eventId, List.of(seatId))))
                .isInstanceOf(ConflictException.class)
                .satisfies(ex -> assertThat(((ConflictException) ex).errorCode()).isEqualTo(ErrorCode.SEAT_ALREADY_TAKEN));

        verify(redisSeatGate, times(1)).release(eventId, List.of(seatId), staleHolderId);
        verify(redisSeatGate, times(2)).hold(eq(eventId), eq(List.of(seatId)), any(UUID.class), anyLong());
        verify(idempotencyKeyRepository, times(1)).deleteInProgress(eq(userId), eq(idempotencyKey), eq(FIXED_NOW));
        verify(idempotencyKeyRepository, never()).markCompleted(any(), any(), any(), anyInt(), any());
    }

    @Test
    void redisFailureDuringGetSeatHolders_failsClosedWithRedisUnavailableException() {
        when(redisSeatGate.hold(eq(eventId), eq(List.of(seatId)), any(UUID.class), eq(FIXED_NOW.toEpochMilli())))
                .thenReturn(HoldOutcome.SEAT_TAKEN);
        RedisUnavailableException unavailable = new RedisUnavailableException("Failed to read seat holders from Redis");
        unavailable.setMetricRecorded(true);
        when(redisSeatGate.getSeatHolders(eventId, List.of(seatId))).thenThrow(unavailable);

        assertThatThrownBy(() -> reservationService.createReservation(
                userId, idempotencyKey, new CreateReservationRequest(eventId, List.of(seatId))))
                .isInstanceOf(RedisUnavailableException.class);

        verify(idempotencyKeyRepository, times(1)).deleteInProgress(eq(userId), eq(idempotencyKey), eq(FIXED_NOW));
    }
}
