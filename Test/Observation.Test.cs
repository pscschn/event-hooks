/*
 * SPDX-License-Identifier: GPL-3.0-or-later
 * Copyright (C) 2026 Pascal Schneider
 */

namespace EventHooks.Test;

[TestClass]
public class ObservationTest
{
    [TestMethod]
    public async Task CanObserve()
    {
        var hub = new EventHub<TestEvent>();
        await hub.SubscribeAsync(new OrderPlacedObserver());

        await hub.PublishAsync(new OrderPlacedEvent());

        Assert.IsTrue(OrderPlacedObserver.InvocationCount > 0);
    }

    [TestMethod]
    public async Task CanUnsubscribe()
    {
        var hub = new EventHub<TestEvent>();

        var unsubscriber = await hub.SubscribeAsync(new OrderPlacedObserver());
        await unsubscriber.DisposeAsync();

        await hub.PublishAsync(new OrderPlacedEvent());

        Assert.IsFalse(OrderPlacedObserver.InvocationCount > 0);
    }

    [TestMethod]
    public async Task CanRouteReliably()
    {
        var hub = new EventHub<TestEvent>();

        await hub.SubscribeAsync(new OrderPlacedObserver());
        await hub.SubscribeAsync(new OrderApprovedObserver());

        await hub.PublishAsync(new OrderPlacedEvent());
        await hub.PublishAsync(new OrderApprovedEvent());
        await hub.PublishAsync(new TestEvent());
        await hub.PublishAsync(new OrderPlacedEvent());

        Assert.IsTrue(OrderPlacedObserver.InvocationCount == 2);
        Assert.IsTrue(OrderApprovedObserver.InvocationCount == 1);
    }
}