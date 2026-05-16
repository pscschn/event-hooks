/*
 * SPDX-License-Identifier: GPL-3.0-or-later
 * Copyright (C) 2026 Pascal Schneider
 */

using System.Collections.Concurrent;

namespace EventHooks;

/// <summary>
/// Event hub for publishing and subscribing to events.
///
/// Supports both persistent observers and scoped event hooks.
/// </summary>
/// <example>
/// Register an observer and publish an event:
/// <code>
/// var hub = new EventHub&lt;TestEvent&gt;();
///
/// await hub.SubscribeAsync(new OrderPlacedObserver());
/// await hub.PublishAsync(new OrderPlacedEvent());
/// </code>
/// </example>
/// <example>
/// Register a hook that runs when an event is published:
/// <code>
/// var hub = new EventHub&lt;TestEvent&gt;();
///
/// await hub.OnPublishedAsync&lt;OrderApprovedEvent&gt;(
///     async e => { });
/// </code>
/// </example>
public sealed class EventHub<TEventBase>(EventHub<TEventBase>.Ctx? ctx = null)
{
    private readonly ConcurrentDictionary<Type, TypedMutex<LinkedList<IObserverBase>>> _observers
        = [];

    private readonly ConcurrentDictionary<Type, TypedMutex<LinkedList<IEventHook>>> _hooks = [];

    private readonly Ctx context = ctx ?? Ctx.Default;

    public async Task<IAsyncDisposable> SubscribeAsync<TEvent>
        (IObserver<TEvent> eventHandler) where TEvent : TEventBase
    {
        if (!_observers.TryGetValue(typeof(TEvent), out var mutex))
        {
            _observers.TryAdd(typeof(TEvent), mutex = new TypedMutex<LinkedList<IObserverBase>>(
                new LinkedList<IObserverBase>()));
        }

        using var guard = await mutex.LockAsync();
        var node = guard.Value.AddLast(eventHandler);

        return new Unsubscriber<IObserverBase>(mutex, node);
    }


    internal async Task<IEventHook> SubscribeHookAsync<TEvent>(EventHook<TEvent> hook) where TEvent : TEventBase
    {
        if (!_hooks.TryGetValue(typeof(TEvent), out var mutex))
        {
            _hooks.TryAdd(typeof(TEvent), mutex = new TypedMutex<LinkedList<IEventHook>>(
                new LinkedList<IEventHook>()));
        }

        using var guard = await mutex.LockAsync();
        var node = guard.Value.AddLast(hook);
        hook.Unsubscriber = new Unsubscriber<IEventHook>(mutex, node);

        return hook;
    }

    /// <summary>
    /// Publishes an event to all registered hooks and observers.
    ///
    /// Invocation order:
    /// 1. OnPublished hooks
    /// 2. Observers
    /// 3. OnError hooks
    /// 4. OnProcessed hooks
    /// </summary>
    /// <remarks>
    /// Publishing an event of the same type recursively as part of 
    /// an observer handler or hook may result in a deadlock.
    /// </remarks>
    public async Task PublishAsync<TEvent>(TEvent evt, Guid? groupId = null) where TEvent : class, TEventBase
    {
        if (evt == null) throw new ArgumentNullException(nameof(evt));

        Stack<Exception> exceptions = [];

        var type = typeof(TEvent);
        IGuard<LinkedList<IEventHook>> hooksGuard = null!;

        if (_hooks.TryGetValue(type, out var hooksMutex))
        {
            hooksGuard = await hooksMutex.LockAsync();
            var list = hooksGuard.Value;

            await EventHook<TEvent>.InvokeAllAsync
                <OnPublishedEventHook<TEvent>, TEvent>(list, evt, guard: hooksGuard, groupId: groupId);

            if (!list.Any()) _hooks.TryRemove(type, out _);
        }


        if (_observers.TryGetValue(type, out var observerMutex))
        {
            using var guard = await observerMutex.LockAsync();
            Stack<Task> stack = null!;

            if (context.RunHandlersConcurrently) stack = [];

            foreach (var observer in guard.Value)
            {
                if (observer is not IObserver<TEvent> cast) continue;

                try
                {
                    await InvokeObserverAsync(cast, evt, stack);
                }
                catch (Exception ex)
                {
                    exceptions.Push(ex);
                }
            }

            if (context.RunHandlersConcurrently)
            {
                await Task.WhenAll(stack);

                foreach (var task in stack)
                {
                    if (task.IsCompleted || task.Exception == null) continue;
                    exceptions.Push(task.Exception);
                }
            }
        }


        if (hooksGuard == null) return;

        if (!hooksGuard.Value.Any())
        {
            hooksGuard.Dispose();
            return;
        }


        foreach (var ex in exceptions)
        {
            await EventHook<TEvent>.InvokeAllAsync
                <OnErrorEventHook<TEvent>, TEvent>(hooksGuard.Value, evt, ex, guard: hooksGuard, groupId: groupId);
        }

        await EventHook<TEvent>.InvokeAllAsync
            <OnProcessedEventHook<TEvent>, TEvent>(hooksGuard.Value, evt, guard: hooksGuard, groupId: groupId);

        hooksGuard.Dispose();
    }

    private async Task InvokeObserverAsync<TEvent>(IObserver<TEvent> observer, TEvent evt, Stack<Task>? stack)
    {
        if (context.RunHandlersConcurrently)
        {
            stack!.Push(observer.HandleAsync(evt));
        }
        else
        {
            await observer.HandleAsync(evt);
        }
    }


    /// <summary>
    /// Create a disposable scope for any hook that is subscribed to it.
    /// <remarks>
    /// The <see cref="HookScope{TEventBase}"/> acts as a proxy to the event hub. 
    /// It unsubscribes all hooks that were subscribed through it when it is disposed. 
    /// </remarks>
    /// </summary>
    public HookScope<TEventBase> CreateHookScope()
    {
        return new HookScope<TEventBase>(this);
    }


    /// <summary>
    /// Unsubscribe all observers that are subscribed to an event of type <typeparamref name="T"/>
    /// </summary>
    public async Task UnsubscribeAllAsync<T>() where T : TEventBase
    {
        _observers.TryRemove(typeof(T), out _);
    }


    /// <summary>
    /// Unsubscribes all observers of a certain type <typeparamref name="TObserver"/> that are subscribed to 
    /// an event of type <typeparamref name="T"/>
    /// </summary>
    public async Task UnsubscribeAllAsync<TObserver, T>() where TObserver : IObserver<T> where T : TEventBase
    {
        if (!_observers.TryGetValue(typeof(T), out var mutex))
        {
            return;
        }

        using var guard = await mutex.LockAsync();

        if (guard.Value == null || guard.Value.First == null) return;

        LinkedListNode<IObserverBase>? node = guard.Value.First;

        do
        {
            if (node.Value is not IObserver<T>) continue;

            guard.Value.Remove(node);
        } while ((node = node?.Next) != null);
    }


    /// <summary>
    /// Subscribe a hook that is invoked after an event of 
    /// type <typeparamref name="T"/> has been fully processed.
    /// </summary>
    public async Task<IEventHook> OnProcessedAsync<T>(
        Func<T, Task> callback,
        Func<T, bool>? predicate = null,
        Guid? groupId = null,
        int lifetime = IEventHook.DefaultLifetime
    ) where T : TEventBase
    {
        var ctx = new EventHookCtx<T>(callback, null, predicate, groupId, lifetime);
        OnProcessedEventHook<T> hook = new(ctx);

        return await SubscribeHookAsync(hook);
    }


    /// <summary>
    /// Subscribe a hook that is invoked when an exception is 
    /// thrown during the processing of an event of type <typeparamref name="T"/>.
    /// </summary>
    public async Task<IEventHook> OnErrorAsync<T>(
        Func<Exception?, Task> callback,
        Func<T, bool>? predicate = null,
        Guid? groupId = null,
        int lifetime = IEventHook.DefaultLifetime
    ) where T : TEventBase
    {
        var ctx = new EventHookCtx<T>(null, callback, predicate, groupId, lifetime);
        OnErrorEventHook<T> hook = new(ctx);
        return await SubscribeHookAsync(hook);
    }


    /// <summary>
    /// Subscribe a hook that is invoked when an exception is 
    /// thrown during the processing of an event of type <typeparamref name="T"/>.
    /// </summary>
    public async Task<IEventHook> OnErrorAsync<T>(
        Func<T, Task> callback,
        Func<T, bool>? predicate = null,
        Guid? groupId = null,
        int lifetime = IEventHook.DefaultLifetime
    ) where T : TEventBase
    {
        var ctx = new EventHookCtx<T>(callback, null, predicate, groupId, lifetime);
        OnErrorEventHook<T> hook = new(ctx);

        return await SubscribeHookAsync(hook);
    }


    /// <summary>
    /// Subscribe a hook that is invoked when an event of type <typeparamref name="T"/> is published.
    /// </summary>
    public async Task<IEventHook> OnPublishedAsync<T>(
        Func<T, Task> callback,
        Func<T, bool>? predicate = null,
        Guid? groupId = null,
        int lifetime = IEventHook.DefaultLifetime
    ) where T : TEventBase
    {
        var ctx = new EventHookCtx<T>(callback, null, predicate, groupId, lifetime);

        OnPublishedEventHook<T> hook = new(ctx);

        return await SubscribeHookAsync(hook);
    }


    /// <summary>
    /// Intercepts all events published while processing <paramref name="e"/>.
    /// </summary>
    /// <param name="e">
    /// The root event whose processing should be traced.
    /// </param>
    /// <param name="callback">
    /// Invoked after <paramref name="e"/> has been processed and receives the intercepted events.
    /// </param>
    /// <param name="groupId">
    /// An optional group ID used to filter events published during processing.
    /// </param>
    /// <param name="predicate">
    /// A condition that determines whether an intercepted event is included.
    /// </param>
    public async Task InterceptAsync<T, TI>(
        TI e,
        Func<IEnumerable<T>, Task> callback,
        Func<T, bool>? predicate = null,
        Guid? groupId = null,
        int lifetime = IEventHook.DefaultLifetime
    ) where T : class, TEventBase
        where TI : class, TEventBase
    {
        Stack<T> interceptedEvents = [];
        IEventHook? onProcessedHook = null;
        ConcurrentStack<Exception?> exceptions = [];

        var onPublishedHook = await OnPublishedAsync(
            onPublished,
            predicate,
            groupId,
            IEventHook.UnlimitedLifetime);

        onProcessedHook = await OnProcessedAsync<TI>(
            onProcessed,
            isMatch,
            groupId,
            lifetime);

        return;

        Task onPublished(T ev)
        {
            if (ev is T evt)
            {
                interceptedEvents.Push(evt);
            }

            return Task.CompletedTask;
        }

        async Task onProcessed(TI e)
        {
            await callback.Invoke(interceptedEvents);
            await onPublishedHook.UnsubscribeAsync();
        }

        bool isMatch(TI processedEvent)
        {
            return e != null && e.Equals(processedEvent);
        }
    }

    public class Ctx
    {
        public bool RunHandlersConcurrently { get; init; }

        public static Ctx Default = new()
        {
            RunHandlersConcurrently = false
        };
    }
}