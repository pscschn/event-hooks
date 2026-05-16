/*
 * SPDX-License-Identifier: GPL-3.0-or-later
 * Copyright (C) 2026 Pascal Schneider
 */

namespace EventHooks.Test;

public class TestEvent
{
    public int Id;
};

public class OrderPlacedEvent : TestEvent;

public class OrderUpdatedEvent : TestEvent;

public class OrderApprovedEvent : TestEvent;

public class OrderPlacedObserver : IObserver<OrderPlacedEvent>
{
    public static int InvocationCount = 0;

    public Task HandleAsync(OrderPlacedEvent e)
    {
        InvocationCount++;
        return Task.CompletedTask;
    }
}

public class OrderApprovedObserver : IObserver<OrderApprovedEvent>
{
    public static int InvocationCount = 0;

    public Task HandleAsync(OrderApprovedEvent e)
    {
        InvocationCount++;
        return Task.CompletedTask;
    }
}

public class FailingObserver : IObserver<OrderApprovedEvent>
{
    public static int InvocationCount = 0;

    public Task HandleAsync(OrderApprovedEvent e)
    {
        InvocationCount++;
        throw new Exception("Planned Exception");
    }
}