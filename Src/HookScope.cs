/*
 * SPDX-License-Identifier: GPL-3.0-or-later
 * Copyright (C) 2026 Pascal Schneider
 */

namespace EventHooks;

/// <summary>
/// Provides a scoped interface for subscribing event hooks <see cref="EventHookCtx{TEvent}"/>
/// to an <see cref="EventHub{TEventBase}"/>.
///
/// When this scope is disposed, all subscriptions created through it are automatically removed.
/// </summary>
public sealed class HookScope<TEventBase> : IAsyncDisposable
{
    private readonly EventHub<TEventBase> _hub;
    private readonly Stack<IEventHook> _hooks = new();

    private bool _disposed = false;

    internal HookScope(EventHub<TEventBase> hub)
    {
        _hub = hub;
    }

    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;
        _disposed = true;

        while (_hooks.TryPop(out var hook))
        {
            await hook.UnsubscribeAsync();
        }
    }

    private void Add(IEventHook hook)
    {
        if (_disposed) throw new ObjectDisposedException(nameof(HookScope<>));
        _hooks.Push(hook);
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
        var hook = await _hub.OnProcessedAsync(callback, predicate, groupId, lifetime);
        Add(hook);
        return hook;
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
        var hook = await _hub.OnErrorAsync(callback, predicate, groupId, lifetime);
        Add(hook);
        return hook;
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
        var hook = await _hub.OnErrorAsync(callback, predicate, groupId, lifetime);
        Add(hook);
        return hook;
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
        var hook = await _hub.OnPublishedAsync(callback, predicate, groupId, lifetime);
        Add(hook);
        return hook;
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
        Func<TEventBase?, bool>? predicate = null,
        Guid? groupId = null,
        int lifetime = IEventHook.DefaultLifetime
    )
        where T : class, TEventBase
        where TI : class, TEventBase
    {
        Stack<T> interceptedEvents = new();
        IEventHook? onProcessedHook = null;

        var onPublishedHook = await OnPublishedAsync<T>(
            onPublished,
            predicate,
            groupId,
            IEventHook.UnlimitedLifetime);


        onProcessedHook = await OnProcessedAsync<TI>(
            onProcessed,
            processedEvent => e != null && e.Equals(processedEvent),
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
    }
}