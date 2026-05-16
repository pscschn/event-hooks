/*
 * SPDX-License-Identifier: GPL-3.0-or-later
 * Copyright (C) 2026 Pascal Schneider
 */

namespace EventHooks.Test;

[TestClass]
public class EventHooksTest
{
    [TestMethod]
    public async Task CanInvokeOnProcessed()
    {
        var hub = new EventHub<TestEvent>();

        await hub.SubscribeAsync(new OrderApprovedObserver());

        var hookCount = 0;
        await hub.OnProcessedAsync<OrderApprovedEvent>(async e =>
        {
            /* The hook should run after observers
             * -> Observer invocation count should have been increased already */
            Assert.IsTrue(OrderApprovedObserver.InvocationCount > 0);
            hookCount++;
        });

        await hub.PublishAsync(new OrderApprovedEvent());
        await hub.PublishAsync(new OrderApprovedEvent());

        Assert.IsTrue(OrderApprovedObserver.InvocationCount == 2);

        /* Hook should by default have lifetime: 1
         * -> Should have been disposed after the first invocation */
        Assert.IsTrue(hookCount == 1);
    }


    [TestMethod]
    public async Task CanInvokeOnPublished()
    {
        var hub = new EventHub<TestEvent>();

        await hub.SubscribeAsync(new OrderApprovedObserver());

        var hookCount = 0;
        await hub.OnProcessedAsync<OrderApprovedEvent>(async e =>
        {
            /* The hook should run before observers
             * -> Observer invocation count should be unchanged */
            Assert.IsTrue(OrderApprovedObserver.InvocationCount == 0);
            hookCount++;
        });

        await hub.PublishAsync(new OrderApprovedEvent());
        await hub.PublishAsync(new OrderApprovedEvent());

        Assert.IsTrue(OrderApprovedObserver.InvocationCount == 2);

        /* Hook should by default have lifetime: 1
         * -> Should have been disposed after the first invocation */
        Assert.IsTrue(hookCount == 1);
    }


    [TestMethod]
    public async Task CanInvokeOnError()
    {
        var hub = new EventHub<TestEvent>();

        await hub.SubscribeAsync(new FailingObserver());

        var hookCount = 0;
        await hub.OnErrorAsync<OrderApprovedEvent>(async (Exception? e) =>
        {
            /* The hook should run before observers
             * -> Observer invocation count should be unchanged */
            Assert.IsNotNull(e);
            hookCount++;
        });

        await hub.PublishAsync(new OrderApprovedEvent());
        await hub.PublishAsync(new OrderApprovedEvent());

        Assert.IsTrue(FailingObserver.InvocationCount == 2);

        /* Hook should by default have lifetime: 1
         * -> Should have been disposed after the first invocation */
        Assert.IsTrue(hookCount == 1);
    }

    [TestMethod]
    public async Task IsReliableLifetime()
    {
        var hub = new EventHub<TestEvent>();

        var publishedCount = 0;
        var processedCount = 0;
        var hook = await hub.OnPublishedAsync<OrderApprovedEvent>(
            async e => publishedCount++, lifetime: 3);
        await hub.OnProcessedAsync<OrderApprovedEvent>(
            async e => processedCount++, lifetime: 6);

        await hub.PublishAsync(new OrderApprovedEvent());
        await hub.PublishAsync(new OrderApprovedEvent());
        await hub.PublishAsync(new OrderApprovedEvent());
        await hub.PublishAsync(new OrderApprovedEvent());

        Assert.IsTrue(publishedCount == 3);
        Assert.IsTrue(processedCount == 4);
    }

    [TestMethod]
    public async Task CanHandleFailingHook()
    {
        var hub = new EventHub<TestEvent>();

        await hub.OnPublishedAsync<OrderApprovedEvent>(async e => throw new Exception("Planned Exception"));

        await hub.PublishAsync(new OrderApprovedEvent());
    }

    [TestMethod]
    public async Task ConfirmsHookPredicate()
    {
        var hub = new EventHub<TestEvent>();
        int id = 4;

        int hookCount = 0;
        await hub.OnPublishedAsync<OrderApprovedEvent>(
            async e => hookCount++, e => e.Id != id);

        await hub.PublishAsync(new OrderApprovedEvent()
        {
            Id = id
        });

        Assert.IsTrue(hookCount == 0);
    }

    [TestMethod]
    public async Task FiltersGroupId()
    {
        var hub = new EventHub<TestEvent>();
        Guid groupId1 = Guid.NewGuid();
        Guid groupId2 = Guid.NewGuid();

        int hookCount = 0;

        await hub.OnPublishedAsync<OrderApprovedEvent>(
            async e => hookCount++, groupId: groupId1);

        await hub.OnPublishedAsync<OrderApprovedEvent>(
            async e => hookCount++, groupId: groupId2);

        await hub.PublishAsync(new OrderApprovedEvent(), groupId1);

        Assert.IsTrue(hookCount == 1);

        await hub.PublishAsync(new OrderApprovedEvent(), groupId2);

        Assert.IsTrue(hookCount == 2);
    }

    [TestMethod]
    public async Task CanIntecept()
    {
        var hub = new EventHub<TestEvent>();
        Guid groupId1 = Guid.NewGuid();
        Guid groupId2 = Guid.NewGuid();

        var e = new OrderPlacedEvent()
        {
            Id = 4
        };

        var updateCount = 0;
        await hub.InterceptAsync(e, async (IEnumerable<OrderUpdatedEvent> events) => { updateCount = events.Count(); },
            groupId: groupId1);

        await hub.OnPublishedAsync<OrderPlacedEvent>(async e =>
        {
            await hub.PublishAsync(new OrderUpdatedEvent(), groupId1);
            await hub.PublishAsync(new OrderUpdatedEvent(), groupId1);
            await hub.PublishAsync(new OrderUpdatedEvent(), groupId2);
        }, groupId: groupId1);

        await hub.PublishAsync(e, groupId1);

        Assert.IsTrue(updateCount == 2);
    }

    [TestMethod]
    public async Task CanScope()
    {
        var hub = new EventHub<TestEvent>();
        var invocations = 0;

        await hub.OnProcessedAsync<OrderPlacedEvent>(
            async e => invocations++, lifetime: IEventHook.UnlimitedLifetime);

        await using (var scope = hub.CreateHookScope())
        {
            await scope.OnProcessedAsync<OrderPlacedEvent>(
                async e => invocations++, lifetime: IEventHook.UnlimitedLifetime);

            await hub.PublishAsync(new OrderPlacedEvent());
        }

        await hub.PublishAsync(new OrderPlacedEvent());

        Assert.IsTrue(invocations == 3);
    }
}