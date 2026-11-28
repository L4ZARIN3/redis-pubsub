<?php

declare(strict_types=1);

namespace HyperfRedisPubSub\Tests\Unit;

use DateTimeImmutable;
use HyperfRedisPubSub\Discovery\DtoHydrator;
use HyperfRedisPubSub\Exception\InvalidHandlerException;
use HyperfRedisPubSub\Exception\SerializationException;
use HyperfRedisPubSub\Tests\Fixtures\CustomerDto;
use HyperfRedisPubSub\Tests\Fixtures\IntBackedStatus;
use HyperfRedisPubSub\Tests\Fixtures\MutableOrderDto;
use HyperfRedisPubSub\Tests\Fixtures\OrderCreatedEvent;
use HyperfRedisPubSub\Tests\Fixtures\OrderStatus;
use HyperfRedisPubSub\Tests\Fixtures\Php84ModernDto;
use HyperfRedisPubSub\Tests\Fixtures\PriorityFlag;
use HyperfRedisPubSub\Tests\Fixtures\TreeNodeDto;
use HyperfRedisPubSub\Tests\Fixtures\UnionAndHookDto;
use PHPUnit\Framework\TestCase;

class DtoHydratorTest extends TestCase
{
    public function testHydratesReadonlyConstructorDtoWithSnakeCaseEnumsNestedAndDates(): void
    {
        $hydrator = new DtoHydrator();
        $metadata = $hydrator->compile(OrderCreatedEvent::class);

        $dto = $hydrator->hydrate([
            'event_id' => 'evt-100',
            'order_id' => 42,
            'total' => 150, // int widening to float
            'status' => 'paid',
            'customer' => [
                'id' => 'cust-1',
                'email' => 'alice@example.com',
            ],
            'created_at' => '2026-11-28T10:00:00+00:00',
        ], $metadata);

        self::assertInstanceOf(OrderCreatedEvent::class, $dto);
        self::assertSame('evt-100', $dto->eventId);
        self::assertSame(42, $dto->orderId);
        self::assertSame(150.0, $dto->total);
        self::assertSame(OrderStatus::Paid, $dto->status);
        self::assertInstanceOf(CustomerDto::class, $dto->customer);
        self::assertSame('cust-1', $dto->customer->id);
        self::assertSame('alice@example.com', $dto->customer->email);
        self::assertInstanceOf(DateTimeImmutable::class, $dto->createdAt);
        self::assertNull($dto->note);
    }

    public function testHydratesMutableDtoWithPublicTypedProperties(): void
    {
        $hydrator = new DtoHydrator();
        $metadata = $hydrator->compile(MutableOrderDto::class);

        $dto = $hydrator->hydrate([
            'order_id' => 99,
            'note' => 'VIP',
        ], $metadata);

        self::assertInstanceOf(MutableOrderDto::class, $dto);
        self::assertSame(99, $dto->orderId);
        self::assertSame('new', $dto->status);
        self::assertSame('VIP', $dto->note);
    }

    public function testSupportsSelfReferencingDtosWithoutInfiniteRecursion(): void
    {
        $hydrator = new DtoHydrator();
        $metadata = $hydrator->compile(TreeNodeDto::class);

        $dto = $hydrator->hydrate([
            'name' => 'child',
            'parent' => [
                'name' => 'root',
                'parent' => null,
            ],
        ], $metadata);

        self::assertInstanceOf(TreeNodeDto::class, $dto);
        self::assertSame('child', $dto->name);
        self::assertInstanceOf(TreeNodeDto::class, $dto->parent);
        self::assertSame('root', $dto->parent->name);
        self::assertNull($dto->parent->parent);
    }

    public function testThrowsSerializationExceptionOnMissingRequiredField(): void
    {
        $hydrator = new DtoHydrator();
        $metadata = $hydrator->compile(OrderCreatedEvent::class);

        $this->expectException(SerializationException::class);
        $hydrator->hydrate([
            'event_id' => 'evt-1',
            'order_id' => 1,
            // missing total
        ], $metadata);
    }

    public function testThrowsSerializationExceptionOnMissingRequiredPublicProperty(): void
    {
        $hydrator = new DtoHydrator();
        $metadata = $hydrator->compile(MutableOrderDto::class);

        $this->expectException(SerializationException::class);
        $hydrator->hydrate([
            'status' => 'paid',
        ], $metadata);
    }

    public function testThrowsSerializationExceptionOnInvalidEnumValue(): void
    {
        $hydrator = new DtoHydrator();
        $metadata = $hydrator->compile(OrderCreatedEvent::class);

        $this->expectException(SerializationException::class);
        $hydrator->hydrate([
            'event_id' => 'evt-1',
            'order_id' => 1,
            'total' => 10.5,
            'status' => 'non_existent_status',
        ], $metadata);
    }

    public function testThrowsSerializationExceptionOnTypeMismatch(): void
    {
        $hydrator = new DtoHydrator();
        $metadata = $hydrator->compile(OrderCreatedEvent::class);

        $this->expectException(SerializationException::class);
        $hydrator->hydrate([
            'event_id' => 'evt-1',
            'order_id' => 'not-an-int',
            'total' => 10.5,
        ], $metadata);
    }

    public function testThrowsInvalidHandlerExceptionForEnumAsDto(): void
    {
        $hydrator = new DtoHydrator();

        $this->expectException(InvalidHandlerException::class);
        $hydrator->compile(OrderStatus::class);
    }

    public function testSupportsPhp84AsymmetricVisibilityVirtualHooksAndUnitEnums(): void
    {
        $hydrator = new DtoHydrator();
        $metadata = $hydrator->compile(Php84ModernDto::class);

        $dto = $hydrator->hydrate([
            'name' => 'job-1',
            'flag' => 'High',
            'locked_state' => 'ignored-because-private-set',
        ], $metadata);

        self::assertInstanceOf(Php84ModernDto::class, $dto);
        self::assertSame('job-1', $dto->name);
        self::assertSame(PriorityFlag::High, $dto->flag);
        self::assertSame('initial', $dto->lockedState);
        self::assertSame(1, $dto->version);
        self::assertSame('job-1:High', $dto->summary);
    }

    public function testThrowsSerializationExceptionForInvalidUnitEnumAndInvalidDateTimeArray(): void
    {
        $hydrator = new DtoHydrator();

        $modernMeta = $hydrator->compile(Php84ModernDto::class);
        try {
            $hydrator->hydrate(['name' => 'x', 'flag' => 'Unknown'], $modernMeta);
            self::fail('Expected SerializationException for invalid UnitEnum value.');
        } catch (SerializationException) {
            $this->addToAssertionCount(1);
        }

        $orderMeta = $hydrator->compile(OrderCreatedEvent::class);
        $this->expectException(SerializationException::class);
        $hydrator->hydrate([
            'event_id' => 'evt-1',
            'order_id' => 1,
            'total' => 10.5,
            'created_at' => ['not' => 'a-date'],
        ], $orderMeta);
    }

    public function testUnitEnumRejectsNonCaseClassConstantsAndSupportsUnionFallbacks(): void
    {
        $hydrator = new DtoHydrator();
        $modernMeta = $hydrator->compile(Php84ModernDto::class);

        foreach (['FOO', 'NUMERIC', 'ALIAS', 'class'] as $constantName) {
            try {
                $hydrator->hydrate(['name' => 'job-const', 'flag' => $constantName], $modernMeta);
                self::fail(sprintf('Expected SerializationException when UnitEnum receives class constant "%s".', $constantName));
            } catch (SerializationException) {
                $this->addToAssertionCount(1);
            }
        }

        $unionDto = new class ('init', PriorityFlag::Normal) {
            public function __construct(
                public string|PriorityFlag $labelOrFlag,
                public PriorityFlag|DateTimeImmutable $flagOrDate,
            ) {
            }
        };

        $unionMeta = $hydrator->compile($unionDto::class);
        $hydrated = $hydrator->hydrate([
            'label_or_flag' => 'ALIAS',
            'flag_or_date' => '2026-11-28T12:00:00+00:00',
        ], $unionMeta);

        self::assertInstanceOf($unionDto::class, $hydrated);
        self::assertSame('ALIAS', $hydrated->labelOrFlag);
        self::assertInstanceOf(DateTimeImmutable::class, $hydrated->flagOrDate);

        $hydratedCase = $hydrator->hydrate([
            'label_or_flag' => 'High',
            'flag_or_date' => 'Normal',
        ], $unionMeta);

        self::assertSame(PriorityFlag::High, $hydratedCase->labelOrFlag);
        self::assertSame(PriorityFlag::Normal, $hydratedCase->flagOrDate);
    }

    public function testSupportsBackedEnumUnionsDateTimeStringFallbacksAndVirtualSetHooks(): void
    {
        $hydrator = new DtoHydrator();
        $meta = $hydrator->compile(UnionAndHookDto::class);

        /** @var UnionAndHookDto $fallbackDto */
        $fallbackDto = $hydrator->hydrate([
            'status_or_label' => 'custom-note',
            'status_or_code' => 404,
            'int_enum_or_label' => '2', // string '2' does NOT match int-backed enum, falls back to string
            'backed_or_unit' => 'High',
            'date_or_note' => 'not-a-date',
            'virtual_name' => '  hello hook  ',
        ], $meta);

        self::assertInstanceOf(UnionAndHookDto::class, $fallbackDto);
        self::assertSame('custom-note', $fallbackDto->statusOrLabel);
        self::assertSame(404, $fallbackDto->statusOrCode);
        self::assertSame('2', $fallbackDto->intEnumOrLabel);
        self::assertSame(PriorityFlag::High, $fallbackDto->backedOrUnit);
        self::assertSame('not-a-date', $fallbackDto->dateOrNote);
        self::assertSame('HELLO HOOK', $fallbackDto->virtualName);

        /** @var UnionAndHookDto $matchedDto */
        $matchedDto = $hydrator->hydrate([
            'status_or_label' => 'paid',
            'status_or_code' => 'cancelled',
            'int_enum_or_label' => 2,
            'backed_or_unit' => 'pending',
            'date_or_note' => '2026-11-28T12:00:00+00:00',
            'virtual_name' => 'ok',
        ], $meta);

        self::assertInstanceOf(UnionAndHookDto::class, $matchedDto);
        self::assertSame(OrderStatus::Paid, $matchedDto->statusOrLabel);
        self::assertSame(OrderStatus::Cancelled, $matchedDto->statusOrCode);
        self::assertSame(IntBackedStatus::Two, $matchedDto->intEnumOrLabel);
        self::assertSame(OrderStatus::Pending, $matchedDto->backedOrUnit);
        self::assertInstanceOf(DateTimeImmutable::class, $matchedDto->dateOrNote);
        self::assertSame('OK', $matchedDto->virtualName);

        try {
            $hydrator->hydrate([
                'status_or_label' => 'ok',
                'status_or_code' => 'ok',
                'int_enum_or_label' => 999,
                'backed_or_unit' => 'paid',
                'date_or_note' => 'ok',
                'virtual_name' => 'ok',
            ], $meta);
            self::fail('Expected SerializationException for unmatched int on IntBackedStatus|string');
        } catch (SerializationException) {
            $this->addToAssertionCount(1);
        }

        $this->expectException(SerializationException::class);
        $hydrator->hydrate([
            'status_or_label' => 'ok',
            'status_or_code' => 'ok',
            'int_enum_or_label' => 'ok',
            'backed_or_unit' => 'unknown-value',
            'date_or_note' => 'ok',
            'virtual_name' => 'ok',
        ], $meta);
    }
}
